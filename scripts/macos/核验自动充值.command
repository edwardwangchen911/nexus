#!/bin/zsh -f
# The same pair of files works in scripts/macos or outputs/acceptance/<release>.
set -eu
umask 077
refuse() {
  print -u2 -- '无法启动核验。请检查项目环境和同版工具，或在前台终端双击打开。'
  exit 2
}
here="${0:A:h}"
case "$here" in
  */scripts/macos) root="${here:h:h}" ;;
  */outputs/acceptance/*) root="${here:h:h:h}" ;;
  *) refuse ;;
esac
if (( $# == 0 )); then
  [[ -t 0 && -t 1 && -t 2 ]] || refuse
  set -- --assist
elif (( $# == 1 )) && [[ "$1" == --status ]]; then
  set --
elif (( $# == 1 )) && [[ "$1" == --next ]]; then
  :
elif (( $# != 2 )) || [[ "$1" != --at ]]; then
  refuse
fi
cd "$root" || refuse
[[ -x .venv/bin/python ]] || refuse
# Execute the exact bytes checked, without handing stdin to the loader.
exec .venv/bin/python -I -B -c '
import hashlib, os, stat, sys
sys.argv.pop(0)
try:
    fd = os.open(sys.argv[0], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as source:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise ValueError
        code = source.read(65536)
        if len(code) != info.st_size or hashlib.sha256(code).hexdigest() != "95a56f5b37d4f9fb313d62baf5aff76d9ca1bcb08cb6561b6c81c673def2a74f":
            raise ValueError
    exec(compile(code, "astra_status.py", "exec"))
except (Exception, KeyboardInterrupt):
    print("无法核验，请检查项目环境与工具完整性。", file=sys.stderr)
    sys.exit(2)
' "$here/astra_status.py" "$@"
