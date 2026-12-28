#include "tcq.h"

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <string.h>

#include "taoserror.h"
#include "tlog.h"
#include "ttime.h"

static bool cqIsValidPrecision(int32_t precision) {
  return precision == TSDB_TIME_PRECISION_MILLI || precision == TSDB_TIME_PRECISION_MICRO ||
         precision == TSDB_TIME_PRECISION_NANO;
}

static bool cqSupportsTimezoneTime(void) {
#ifdef TD_ASTRA
  return false;
#else
  return true;
#endif
}

static int32_t cqTimeError(const char *operation, int32_t code) {
  uError("%s failed, code:%s", operation, tstrerror(code));
  TAOS_RETURN(code);
}

static int32_t cqMultiplyTicks(int64_t value, int64_t factor, int64_t *ticks) {
  if (value > INT64_MAX / factor) {
    return TSDB_CODE_TMQ_CQ_TIME_OVERFLOW;
  }
  *ticks = value * factor;
  return TSDB_CODE_SUCCESS;
}

int32_t cqParseTimeInput(const SCqTimeInput *input, int32_t precision, timezone_t timezone, int64_t *offset) {
  if (input == NULL || offset == NULL || !cqIsValidPrecision(precision)) {
    return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_INVALID_TIME);
  }

  int64_t ticks = 0;
  switch (input->type) {
    case CQ_TIME_INPUT_MILLISECONDS: {
      if (input->milliseconds <= 0) {
        return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_INVALID_TIME);
      }
      int32_t code = cqMultiplyTicks(input->milliseconds, TSDB_TICK_PER_SECOND(precision) / MILLISECOND_PER_SECOND,
                                     &ticks);
      if (code != TSDB_CODE_SUCCESS) {
        return cqTimeError(__func__, code);
      }
      break;
    }
    case CQ_TIME_INPUT_STRING: {
      if (!cqSupportsTimezoneTime()) {
        return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
      }
      if (input->string == NULL || input->string[0] == '\0') {
        return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_INVALID_TIME);
      }
      size_t length = strlen(input->string);
      if (length > INT32_MAX) {
        return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_INVALID_TIME);
      }
      int32_t code = taosParseTime(input->string, &ticks, (int32_t)length, precision, timezone);
      if (code == (int32_t)TAOS_SYSTEM_ERROR(EOVERFLOW) || code == (int32_t)TAOS_SYSTEM_ERROR(ERANGE)) {
        return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_TIME_OVERFLOW);
      }
      if (code != TSDB_CODE_SUCCESS || ticks <= 0) {
        return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_INVALID_TIME);
      }
      break;
    }
    default:
      return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_INVALID_TIME);
  }

  uDebug("%s parsed input type:%d, precision:%d", __func__, input->type, precision);
  *offset = ticks;
  return TSDB_CODE_SUCCESS;
}

int32_t cqDelaySecondsToTicks(int64_t seconds, int32_t precision, int64_t *ticks) {
  if (ticks == NULL || seconds < 0 || !cqIsValidPrecision(precision)) {
    return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_INVALID_TIME);
  }
  int32_t code = cqMultiplyTicks(seconds, TSDB_TICK_PER_SECOND(precision), ticks);
  if (code != TSDB_CODE_SUCCESS) {
    return cqTimeError(__func__, code);
  }
  uDebug("%s converted delay seconds:%" PRId64 ", precision:%d, ticks:%" PRId64, __func__, seconds, precision, *ticks);
  return TSDB_CODE_SUCCESS;
}

static int32_t cqPrepareInterval(const SCqTimeConfig *config, bool requireTimezone, int64_t *duration, char *unit) {
  if (config == NULL || !cqIsValidPrecision(config->precision) || config->start <= 0 ||
      (config->hasEnd && config->end <= config->start) || config->delayTicks < 0 || config->intervalValue <= 0) {
    return TSDB_CODE_TMQ_CQ_INVALID_TIME;
  }

  *unit = config->intervalUnit;
  if (IS_CALENDAR_TIME_DURATION(*unit) || IS_CALENDAR_DAY_DURATION(*unit)) {
    if (!cqSupportsTimezoneTime()) {
      return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    }
    if (requireTimezone && config->timezone == NULL) {
      return TSDB_CODE_TMQ_CQ_INVALID_TIME;
    }
  }

  int64_t nanosPerUnit;
  switch (*unit) {
    case 'n':
    case 'N':
      *unit = 'n';
      *duration = config->intervalValue;
      return TSDB_CODE_SUCCESS;
    case 'q':
    case 'Q':
      *unit = 'n';
      return cqMultiplyTicks(config->intervalValue, 3, duration);
    case 'y':
    case 'Y':
      *unit = 'n';
      return cqMultiplyTicks(config->intervalValue, 12, duration);
    case 'b':
      nanosPerUnit = 1;
      break;
    case 'u':
      nanosPerUnit = NANOSECOND_PER_USEC;
      break;
    case 'a':
      nanosPerUnit = NANOSECOND_PER_MSEC;
      break;
    case 's':
      nanosPerUnit = NANOSECOND_PER_SEC;
      break;
    case 'm':
      nanosPerUnit = NANOSECOND_PER_MINUTE;
      break;
    case 'h':
      nanosPerUnit = NANOSECOND_PER_HOUR;
      break;
    case 'd':
      nanosPerUnit = NANOSECOND_PER_DAY;
      break;
    case 'w':
      nanosPerUnit = NANOSECOND_PER_WEEK;
      break;
    default:
      return TSDB_CODE_TMQ_CQ_INVALID_TIME;
  }

  int64_t nanosPerTick = NANOSECOND_PER_SEC / TSDB_TICK_PER_SECOND(config->precision);
  if (nanosPerUnit >= nanosPerTick) {
    return cqMultiplyTicks(config->intervalValue, nanosPerUnit / nanosPerTick, duration);
  }
  *duration = config->intervalValue / (nanosPerTick / nanosPerUnit);
  return *duration > 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_TMQ_CQ_INVALID_TIME;
}

int32_t cqValidateTimeConfig(const SCqTimeConfig *config) {
  int64_t duration = 0;
  char    unit = 0;
  int32_t code = cqPrepareInterval(config, true, &duration, &unit);
  if (code != TSDB_CODE_SUCCESS) {
    return cqTimeError(__func__, code);
  }
  uDebug("%s validated interval value:%" PRId64 ", unit:%c, precision:%d", __func__, config->intervalValue,
         config->intervalUnit, config->precision);
  return TSDB_CODE_SUCCESS;
}

int32_t cqValidateTimeConfigValues(const SCqTimeConfig *config) {
  int64_t duration = 0;
  char    unit = 0;
  int32_t code = cqPrepareInterval(config, false, &duration, &unit);
  return code == TSDB_CODE_SUCCESS ? code : cqTimeError(__func__, code);
}

static int32_t cqCalendarWindowEnd(const SCqTimeConfig *config, int64_t readOffset, int64_t duration, char unit,
                                   int64_t *end) {
  int64_t seconds = readOffset / TSDB_TICK_PER_SECOND(config->precision);
  time_t  localSeconds = (time_t)seconds;
  if ((int64_t)localSeconds != seconds) {
    return TSDB_CODE_TMQ_CQ_TIME_OVERFLOW;
  }
  if (IS_CALENDAR_DAY_DURATION(unit)) {
    struct tm local;
    if (taosLocalTime(&localSeconds, &local, NULL, 0, config->timezone) == NULL) {
      return TSDB_CODE_TMQ_CQ_TIME_OVERFLOW;
    }
    int64_t dayTicks = NANOSECOND_PER_DAY / (NANOSECOND_PER_SEC / TSDB_TICK_PER_SECOND(config->precision));
    if (duration / dayTicks > INT_MAX - local.tm_mday) {
      return TSDB_CODE_TMQ_CQ_TIME_OVERFLOW;
    }
  }

  int64_t candidate = taosTimeAdd(readOffset, duration, unit, config->precision, config->timezone);
  if (candidate <= readOffset) {
    return TSDB_CODE_TMQ_CQ_TIME_OVERFLOW;
  }
  *end = candidate;
  return TSDB_CODE_SUCCESS;
}

int32_t cqComputeNextWindow(const SCqTimeConfig *config, int64_t readOffset, int64_t now, SCqWindow *window,
                            ECqWindowStatus *status) {
  if (window == NULL || status == NULL || readOffset <= 0) {
    return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_INVALID_TIME);
  }
  int64_t duration = 0;
  char    unit = 0;
  int32_t code = cqPrepareInterval(config, true, &duration, &unit);
  if (code != TSDB_CODE_SUCCESS) {
    return cqTimeError(__func__, code);
  }

  SCqWindow       next = {.start = readOffset, .end = readOffset};
  ECqWindowStatus nextStatus = CQ_WINDOW_WAIT;
  if (config->hasEnd && readOffset >= config->end) {
    nextStatus = CQ_WINDOW_COMPLETE;
  } else {
    if (now < INT64_MIN + config->delayTicks) {
      return cqTimeError(__func__, TSDB_CODE_TMQ_CQ_TIME_OVERFLOW);
    }
    int64_t limit = now - config->delayTicks;
    if (config->hasEnd && config->end < limit) {
      limit = config->end;
    }
    if (limit > readOffset) {
      if (IS_CALENDAR_TIME_DURATION(unit) || IS_CALENDAR_DAY_DURATION(unit)) {
        code = cqCalendarWindowEnd(config, readOffset, duration, unit, &next.end);
        if (code != TSDB_CODE_SUCCESS) {
          return cqTimeError(__func__, code);
        }
        if (next.end > limit) {
          next.end = limit;
        }
      } else {
        next.end = duration >= limit - readOffset ? limit : readOffset + duration;
      }
      nextStatus = CQ_WINDOW_READY;
    }
  }

  uDebug("%s status:%d, read:%" PRId64 ", end:%" PRId64, __func__, nextStatus, readOffset, next.end);
  *window = next;
  *status = nextStatus;
  return TSDB_CODE_SUCCESS;
}
