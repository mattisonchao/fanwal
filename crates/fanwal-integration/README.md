# fanwal-integration

fanwal's integration tests on [compio-sim](https://github.com/mattisonchao/compio-sim): the public API end to end (appends, cursors, roll-over, trim, truncate, format V1 and the move to V2, metrics), races between them, process crashes, power loss and disk faults, each run under many seeds with virtual time and a simulated disk. The seed picks the I/O mode and the log's sizes. They build only with `--cfg compio_sim` on Linux; run them with `just sim-test`.

Part of [fanwal](https://github.com/mattisonchao/fanwal).
