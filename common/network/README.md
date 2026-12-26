# network

## Windows local AF_UNIX close notification limitation

On Windows local AF_UNIX stream sockets, `NotifyClose` cannot report that a
peer closes fully after it has already called `CloseWrite`. AFD reports its
hang-up at the FIN (the half-close) itself and does not expose a distinct
event, state or error for the later full close until the local socket performs
I/O. `SIO_TCP_INFO` is TCP-only and is not used for AF_UNIX.

Consequently, in `bufio.CopyConn`, after one direction has half-closed and the
peer later closes fully while the reverse direction is idle, the idle reverse
relay and its resources may stay active indefinitely. They are released by
terminal I/O (for example a failed write), context cancellation, or an
explicit relay or connection close. A FIN is never treated as a full close.

Observed on Windows 10 build 19044 (amd64) with Go 1.27.4. Other Windows builds
are unverified. The Unix build-tag implementations keep the existing close
watcher; Linux retains its peer-close regression test.

This limitation is specific to Windows local AF_UNIX. The full root consumer
matrix, BSD runtime and cross-platform lifecycle/resource convergence remain
open. The JieJieBox root pin remains `05b87adf9973`.
