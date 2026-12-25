// Ends a runner whose test is gone. The tests set EXAMPLE_END_WITH_STDIN for the programs that they
// start, and hold the other end of their stdin for as long as they run. A runner whose test was
// killed would go on calling botcore for ever. The programs of ../../../example do the same.
if (process.env.EXAMPLE_END_WITH_STDIN) {
  process.stdin.once("end", () => {
    console.error("the test that started this process is gone");
    process.exit(1);
  });
  process.stdin.resume();
  process.stdin.unref?.(); // it doesn't keep the process. A file, as /dev/null is one, has no unref
}
