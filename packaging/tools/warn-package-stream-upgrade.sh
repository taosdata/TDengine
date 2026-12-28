warn_package_stream_upgrade() {
    case "${1##*:}" in
        3.3.6|3.3.6[.+~-]*) ;;
        *) return 0 ;;
    esac

    if echo "${2##*:}" | awk -F '[.+~-]' '
        $1 ~ /^[0-9]+$/ && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ &&
        ($1 > 3 || ($1 == 3 && ($2 > 3 || ($2 == 3 && $3 >= 8)))) { found = 1 }
        END { exit !found }
    '; then
        echo "WARNING: TDengine TSDB server upgrade from $1 to $2 requires legacy stream cleanup and recreation." >&2
        echo 'Before upgrading, back up mnode metadata and complete all cleanup steps in the compatibility instructions: https://docs.tdengine.com/stream-processing/instructions/#compatibility-notes' >&2
        echo 'If legacy stream metadata remains, taosd may fail to start.' >&2
    fi
}
