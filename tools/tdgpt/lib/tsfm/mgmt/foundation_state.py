# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""State machine helpers for foundation model lifecycle management.

Covers: state reconciliation from worker liveness, operation outcome recording,
and the compare-and-set write path that keeps model_state consistent under
concurrent requests.
"""

import time

from lib.log import AppLogger
from lib.tsfm.mgmt import foundation_util
from lib.tsfm.mgmt.foundation_models_db import get_dao
from lib.tsfm.mgmt.model_state_machine import ModelStateManager, ModelStateTransitionError
from lib.tsfm.mgmt.response_event import RUNTIME_RESOURCE_NAME, OperationType, TaskStatus

# States that describe a settled model instead of one an operation is moving. A
# worker that dies -- or one started from the CLI -- leaves exactly these wrong,
# and nothing else corrects them, so they are re-derived from the pid files.
_SETTLED_STATES = frozenset({"missing", "downloading", "idle", "started"})

# Operation statuses that still own a model's state: the work is queued, running,
# or waiting for a retry, so nothing else may decide where the model is.
INFLIGHT_STATUSES = frozenset({TaskStatus.QUEUED.value, TaskStatus.RUNNING.value, "deferred"})

# How often a state write is retried when another process moves the state between
# the read and the compare-and-set. Three attempts cover a burst of two requests;
# beyond that the caller is told instead of looping.
STATE_UPDATE_ATTEMPTS = 3


def settled_state_from_workers(model, is_running, downloaded=None):
    """Return the settled state worker liveness implies, or None to leave it be.

    ``model_state`` is only written when an operation completes, so a worker that
    exited without a recorded stop -- crashed, killed, or gone after a restart --
    leaves the row at ``started``, and a worker started from the CLI leaves it at
    ``idle``. ``started`` only permits a transition to ``stopping``, so a stale
    one refuses the next start *and* every delete; the model is wedged until
    someone edits the database. The pid files are the authority here for the same
    reason they are at startup.

    Transient states (``starting``/``stopping``/``deleting``) are never judged
    here: an operation owns them, and the worker it is about to spawn may
    legitimately not exist yet. ``deleting`` is additionally driven by the
    restart re-queue mechanism.

    Args:
        model: The model row to judge.
        is_running: Whether that model's worker process is alive.
        downloaded: Whether its files are installed, when that was checked against
            the inventory; defaults to the cached flag. ``idle`` and ``missing``
            are told apart by this, so a stale flag would name a state the files
            contradict.

    Returns:
        str: The state the files and the processes describe, or None when the
            stored state already says it (or is not one this function judges).
    """
    stored = model.model_state or "missing"
    if stored not in _SETTLED_STATES:
        return None

    if downloaded is None:
        downloaded = model.downloaded

    if is_running:
        implied = "started"
    elif downloaded:
        implied = "idle"
    else:
        implied = "missing"

    return None if implied == stored else implied


def _has_inflight_operation(dao, model_name):
    """Whether any operation for this model is still queued, running or retrying.

    Used to decide who owns a transient state: an operation that has not reported
    an outcome yet owns it, and its worker may simply not exist yet. `deferred` is
    stored as `queued` with a `retry_after` in the payload, but it is matched here
    too so a row written by an older version cannot be mistaken for a dead one.
    """
    return any(
        op.status in INFLIGHT_STATUSES
        for op in dao.list_async_operations(model_name=model_name, active_only=True)
    )


def refresh_model_state(dao, model, live):
    """Write the state the host's own records describe onto one row, before judging it.

    A request decides what may be done to a model from ``model_state``, but that
    column is only written when an operation completes. Two records are therefore
    asked again here -- the pid files and the installed-resource inventory, the
    same sources ``reconcile_model_running_state`` uses at startup -- and any
    difference is written, so the request and the state machine judge the same,
    real state instead of the lifecycle a crash (or a CLI operation) left behind.

    ``models.running`` and ``models.downloaded`` are the cached copies of those two
    answers. They go stale in both directions and are what start/stop decide on, so
    they are corrected in the same write. One conditional UPDATE carries all three
    fields: a crash between two writes is what left a state saying "installed" next
    to a flag saying "not downloaded", which reconciliation then "corrected" in the
    wrong direction.

    Two states are left alone, because they are owned by something other than a
    worker: ``downloading`` while a download is in flight, and ``deleting`` while
    a restart re-queues it. ``starting``/``stopping`` are corrected only when no
    operation for this model is in flight -- otherwise their worker may simply not
    exist yet.

    Args:
        dao: Foundation models DAO.
        model: Model row fetched for this request.
        live: Result of ``foundation_util.live_worker_names()`` -- a list of
            names, or None when liveness could not be determined.

    Returns:
        tuple:
            model: The model to judge, carrying the corrected values.
            error: None, or why the state cannot be trusted -- liveness is unknown,
                or the correction could not be written. A caller that decides on
                that state must refuse the request rather than guess.
    """
    if live is None:
        # An unreadable liveness is not evidence that a model is stopped, and the
        # cached flags cannot be checked either. Refuse instead of guessing: the
        # wrong guess either spawns a second worker or refuses a legitimate stop.
        return model, (
            "Cannot verify whether a model worker is running: "
            "`taosanodectl model status` did not answer"
        )

    if model.model_state == "downloading" and (
        foundation_util.get_active_download_op(model.name)
        or model.name in foundation_util.cli_inflight_downloads()
    ):
        # A download is genuinely in flight and owns the state; its completion
        # advances it. Do not mistake the missing worker for a dead download.
        # Include the CLI task file check so a post-restart interrupted row
        # (get_active_download_op returns None) is not prematurely "repaired"
        # to idle/missing while the CLI child is still writing.
        return model, None

    live_names = set(live)

    for attempt in range(1, STATE_UPDATE_ATTEMPTS + 1):
        is_running = model.name in live_names

        # A live worker proves its own files are installed, so the inventory is
        # only needed to judge a model that is not running. Re-probe on each
        # attempt so the value is consistent with the freshly-read model row.
        inventory = None
        if not is_running:
            inventory = foundation_util.installed_resource_names()

        installed = None if inventory is None else model.name in inventory
        settled = settled_state_from_workers(model, is_running, installed)

        if settled is None and model.model_state in ("starting", "stopping"):
            # A start or stop that never reported an outcome. Correct it only when
            # no operation owns the state: a start that has not spawned its worker
            # yet looks exactly like this from the outside.
            if not _has_inflight_operation(dao, model.name):
                settled = "started" if is_running else "idle"

        updates = {}
        if settled is not None and settled != model.model_state:
            updates["model_state"] = settled
        if bool(model.running) != is_running:
            updates["running"] = is_running
        if installed is not None and bool(model.downloaded) != installed:
            updates["downloaded"] = installed

        if not updates:
            return model, None

        if dao.update_model_if_state_unchanged(
            model.name, model.model_state or "missing", **updates
        ):
            AppLogger.info(
                "Repaired model '%s' from the host's own records: %s",
                model.name,
                ", ".join(f"{field}={value}" for field, value in updates.items()),
            )
            for field, value in updates.items():
                setattr(model, field, value)
            return model, None

        # Another writer moved the state between the read and this write. Re-read
        # and recompute instead of overwriting the answer they just recorded.
        fresh = dao.get_model(model.name)
        if fresh is None:
            return model, f"Model '{model.name}' disappeared while its state was reconciled"

        AppLogger.info(
            "Model '%s' changed state while reconciling (attempt %d); re-reading",
            model.name,
            attempt,
        )
        model = fresh

    return model, (
        f"Cannot reconcile the state of model '{model.name}': "
        "it kept changing while the request was processed"
    )


def _describe_transition(current_state, operation, operation_status):
    """Return ``(next_state, error_message)`` for one operation outcome."""
    try:
        next_state = ModelStateManager.calculate_next_state(
            operation=operation,
            operation_status=operation_status,
            current_state=current_state,
        )
        return next_state, None
    except (ValueError, ModelStateTransitionError) as exc:
        return None, str(exc)


def _completion_flags(operation, model_name):
    """Legacy columns an operation leaves behind once it succeeded.

    They are written in the *same* UPDATE as ``model_state``: two writes can be
    interrupted between them, and that leaves a state saying "installed" next to a
    flag saying "not downloaded". Reconciliation reads the flag to decide what the
    state should be, so such a pair is then corrected in the wrong direction.
    """
    if model_name == RUNTIME_RESOURCE_NAME:
        # The runtime is a resource without a model row of its own.
        return {}

    if operation == OperationType.DOWNLOAD.value:
        return {"downloaded": True}
    if operation == OperationType.START.value:
        return {"running": True}
    if operation == OperationType.DOWNLOAD_START.value:
        # Combined operation: a successful completion means the model was
        # downloaded AND its service started.
        return {"downloaded": True, "running": True}
    if operation == OperationType.STOP.value:
        return {"running": False}
    if operation == OperationType.DELETE.value:
        return {"downloaded": False, "running": False}
    return {}


def _apply_operation_outcome(dao, model_name, operation, operation_status, flags=None):
    """Record one operation outcome as a single conditional write.

    ``model_state`` is derived from the state the row actually holds, and the
    write only lands if that state is still the one it was derived from. Two
    workers recording outcomes at the same time would otherwise both read the same
    state and the later write would silently replace the earlier answer; here the
    loser re-reads and judges its operation against the state that now exists.

    ``flags`` are the legacy columns of a successful operation, written together
    with the state so the two can never disagree.

    Args:
        dao: Foundation models DAO.
        model_name: Model (or runtime resource) name.
        operation: Operation type the outcome belongs to.
        operation_status: queued/running/completed/failed/interrupted.
        flags: Extra model columns to write in the same statement.

    Returns:
        None on success, or an error message when the transition is refused or the
        row would not stop moving.
    """
    for attempt in range(1, STATE_UPDATE_ATTEMPTS + 1):
        model = dao.get_model(model_name)
        if not model:
            # No row: the shared runtime, or a model deleted underneath us.
            return None

        current = model.model_state or "missing"

        target = ModelStateManager.STATE_TRANSITIONS.get((operation, operation_status))
        if target is not None and target.value == current:
            # The outcome is already recorded: the winner of a race wrote exactly
            # this state. The legacy flags (downloaded, running) may still be
            # stale if this writer lost the CAS after setting the state but
            # before writing the flags — write them now without a state condition
            # since the target state is already in place.
            if flags:
                dao.update_model(model_name, **flags)
            return None

        next_state, error = _describe_transition(current, operation, operation_status)
        if error:
            AppLogger.error("Failed to advance model_state for %s: %s", model_name, error)
            return error

        fields = dict(flags or {})
        if next_state != current:
            fields["model_state"] = next_state
        if not fields:
            return None

        if dao.update_model_if_state_unchanged(model_name, current, **fields):
            return None

        AppLogger.info(
            "model_state of '%s' moved while recording '%s/%s' (attempt %d); re-reading",
            model_name,
            operation,
            operation_status,
            attempt,
        )

    error = (
        f"Cannot record '{operation}/{operation_status}' for model '{model_name}': "
        "its state kept changing"
    )
    AppLogger.error(error)
    return error


def advance_model_state(dao, model_name, operation, operation_status):
    """Update model_state in the DB based on an operation/status transition.

    Called both when an operation is first queued and when it completes, so
    model_state tracks the full lifecycle rather than only terminal outcomes.
    Silently skips models not in the catalog (e.g. the shared runtime).

    Returns None on success, or an error message string if the transition is invalid.
    """
    return _apply_operation_outcome(dao, model_name, operation, operation_status)


def state_conflict_response(operation, model_name, reason, ip):
    """Answer an operation whose state could not be recorded.

    Reached when the state moved between the request being judged and its row
    being written -- two requests for the same model, or a worker finishing at the
    same moment. That is "try again", not "the server is broken": the client gets
    a retryable answer in its own terms, and the state machine's wording stays in
    the log, where it belongs.

    Args:
        operation: Verb for the message ("start", "delete", "download and start").
        model_name: Model (or runtime resource) name.
        reason: Why the transition was refused; logged, not returned.
        ip: Client address, for the log line.

    Returns:
        tuple: (response_dict, 503)
    """
    AppLogger.error("%s refused for '%s': %s, ip:%s", operation, model_name, reason, ip)
    return {
        "status": "error",
        "message": (
            f"Cannot {operation} '{model_name}' right now: its state changed while "
            "the request was processed. Retry in a moment."
        ),
        "model_name": model_name,
    }, 503


def _repair_after_refused_transition(dao, model_name, operation, status, error):
    """Escalate a refused completion, then re-derive the state from the workers.

    An operation that has already finished must not quietly leave ``model_state``
    describing something else. The refusal is logged as an error -- it used to be
    a single log line indistinguishable from any other -- and the pid files are
    asked right away, so a state left stale by a crash is corrected now instead of
    at the next request or restart.

    The operation's legacy flags are deliberately not written here: they would
    describe an outcome the state machine just refused. The local inventory
    reconciles them the next time the model is listed or applied.
    """
    AppLogger.error(
        "Operation '%s/%s' finished for model '%s' but its state was not recorded: %s",
        operation,
        status,
        model_name,
        error,
    )

    model = dao.get_model(model_name)
    if model is None:
        return

    _, repair_error = refresh_model_state(dao, model, foundation_util.live_worker_names())
    if repair_error:
        AppLogger.error(
            "Cannot reconcile model '%s' after the refused transition: %s",
            model_name,
            repair_error,
        )


def complete_async_operation(task_id, model_name, operation, status, error=None):
    """Mark an async operation as completed or failed, and update model state.

    Args:
        task_id: Unique task identifier
        model_name: Name of the model being operated on
        operation: Operation type (download, start, stop, delete)
        status: Final status (TaskStatus enum value)
        error: Optional error message (for failed status)
    """
    dao = get_dao()
    operation_info = dao.get_async_operation(task_id)
    if not operation_info:
        AppLogger.warning("Task %s not found for completion update", task_id)
        return

    now = time.time()
    fields = {
        "status": status,
        "completed_at": now,
        "error": error if error else None,
        # The due time only means something while the task is queued for a retry;
        # leaving it behind on a finished row would make it look claimable.
        "retry_after": None,
    }
    # 100 only describes a successful finish. A failed operation keeps whatever
    # its last phase reported, which /status derives from the task file (see
    # _apply_download_phase); forcing 100 there would contradict the phase view.
    if status == TaskStatus.COMPLETED.value:
        fields["progress"] = 100
    dao.update_async_operation(task_id, **fields)

    duration = now - operation_info.created_at
    AppLogger.info(
        "Task %s (%s on %s) completed with status=%s (duration=%.2fs)",
        task_id,
        operation,
        model_name,
        status,
        duration,
    )

    # One write carries both the state and the legacy flags of a successful
    # operation, so an interruption cannot leave them describing different
    # lifecycles (see _completion_flags).
    flags = _completion_flags(operation, model_name) if status == TaskStatus.COMPLETED.value else {}
    err = _apply_operation_outcome(dao, model_name, operation, status, flags)
    if err:
        _repair_after_refused_transition(dao, model_name, operation, status, err)

    dao.cleanup_old_operations(days=1)


def reconcile_model_running_state():
    """Rebuild the cached `running` flag and `model_state` from live workers.

    A model worker is not a child of this service: Models.start detaches it into a
    session of its own, so it survives a restart of the API. The cached column,
    however, is only written when *this* API observes a start or a stop, so after
    a restart it can hold either answer wrongly -- and both directions are
    user-visible. A dead worker that still looks running refuses every start; a
    live worker that looks stopped refuses every stop, and a forced replace is
    allowed to overwrite the files it has loaded.

    ``model_state`` goes stale in exactly the same way. A worker that died without
    a recorded stop leaves the row at ``started``, which the state machine only
    lets move to ``stopping`` -- so the model can be neither started nor deleted
    until the row is corrected. That is what this pass does for every settled
    state, after fixing the transient ones an interrupted operation leaves.

    So the pid files are asked instead (the same source the delete path trusts)
    and their answer is written. The installed-resource inventory is asked for the
    same reason -- ``downloaded`` is only a cache of it -- and it is what tells a
    model whose directory was removed (``missing``) from one that is merely
    stopped (``idle``). Liveness that could not be probed changes nothing: an
    unknown answer is not evidence that a model is stopped.

    Returns:
        int: Number of model rows whose `running` flag was corrected.
    """
    live = foundation_util.live_worker_names()
    if live is None:
        AppLogger.warning(
            "Skipping model running-state reconciliation: worker liveness is unknown"
        )
        return 0

    running_names = set(live)

    # The same inventory the request path reads: `downloaded` is only a cache of
    # it, and `idle`/`missing` are told apart by whether the files are there. An
    # unreadable inventory changes nothing -- an unknown answer is not evidence
    # that a model was removed.
    inventory = foundation_util.installed_resource_names()
    installed_names = None if inventory is None else set(inventory)

    dao = get_dao()
    corrected = 0
    for model in dao.list_models():
        is_running = model.name in running_names
        installed = None if installed_names is None else model.name in installed_names

        flags = {}
        if model.running != is_running:
            flags["running"] = is_running
        if installed is not None and bool(model.downloaded) != installed:
            flags["downloaded"] = installed

        if flags and dao.update_model(model.name, **flags):
            if "running" in flags:
                corrected += 1
            AppLogger.info(
                "Reconciled model '%s' host state: %s",
                model.name,
                ", ".join(f"{field}={value}" for field, value in flags.items()),
            )
            for field, value in flags.items():
                setattr(model, field, value)

        # Reconcile model_state for transient states left behind by an interrupted
        # operation, then for the settled states a dead worker leaves wrong.
        # Deleting is excluded: its re-queue mechanism drives the final state.
        # Downloading is skipped when the CLI task file shows the child is still
        # applying — fail_stale_running_operations interrupts the row but a
        # detached resource-apply child may still be writing the model directory.
        stale_state = model.model_state
        if stale_state == "starting":
            # The start was interrupted; no worker launched or it was killed.
            dao.update_model(model.name, model_state="idle")
            AppLogger.info("Reconciled model '%s' model_state: starting -> idle", model.name)
        elif stale_state == "stopping":
            # If the worker is still alive the stop never completed; revert to started.
            # If the worker is gone the model is effectively stopped; treat as idle.
            next_state = "started" if is_running else "idle"
            dao.update_model(model.name, model_state=next_state)
            AppLogger.info(
                "Reconciled model '%s' model_state: stopping -> %s", model.name, next_state
            )
        else:
            # `started` with no worker is the crash case: the row names a state
            # that only permits `stopping`, so both the next start and every
            # delete would be refused. `idle`, `missing` and `downloading` are
            # corrected the same way, from the pid files and the installed files.
            # Exception: skip the correction for `downloading` when the CLI task
            # file reports the child is still applying — the interrupted row
            # means the API restarted, not that the child is done.
            if stale_state == "downloading" and model.name in foundation_util.cli_inflight_downloads():
                AppLogger.info(
                    "Skipping reconcile of model '%s' model_state: CLI apply is still in flight",
                    model.name,
                )
                continue
            settled = settled_state_from_workers(model, is_running, downloaded=installed)
            if settled is not None:
                dao.update_model(model.name, model_state=settled)
                AppLogger.info(
                    "Reconciled model '%s' model_state: %s -> %s",
                    model.name,
                    stale_state,
                    settled,
                )

    AppLogger.info(
        "Model running-state reconciliation complete: %d corrected (live workers: %s)",
        corrected,
        ", ".join(live) or "none",
    )
    return corrected


def reconcile_local_model_state(model_name, local_model):
    """Synchronize cached model state from the authoritative local inventory."""
    if local_model is None:
        foundation_util.update_model_state(model_name, downloaded=False)
        return
    foundation_util.update_model_state(
        model_name,
        downloaded=(local_model.get("install_status") == "installed"),
        running=(local_model.get("service_status") == "running"),
    )
