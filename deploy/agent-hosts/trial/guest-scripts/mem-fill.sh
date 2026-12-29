# Runs INSIDE the guest: holds about @MB@ MiB of the guest's memory for
# @HOLD@ seconds. `tail` has to keep the one long line in memory while the
# reader behind it sleeps.
echo "FILL-START $(grep MemTotal /proc/meminfo)"
head -c @MB@m /dev/zero | tr '\0' 'x' | tail -n 1 | { sleep @HOLD@; echo "HELD $(grep MemAvailable /proc/meminfo)"; wc -c; }
echo FILL-END
