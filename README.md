# raft-lite

raft in go, written from [the paper](https://raft.github.io/raft.pdf). mostly a learning
project, I wanted to see how many of the subtle bits I'd get wrong (answer: a few).

the core has no networking. every RPC is just a method (`HandleVote`, `HandleAppend`,
`HandleInstallSnapshot`) that takes a request and returns a response, so tests can set up
weird states directly instead of fighting timers.

done:
- leader election (randomised timeouts, the up-to-date check from 5.4.1)
- log replication, truncating conflicting entries
- term/vote/log persisted before replying (tmp file, fsync, rename, fsync the dir)
- snapshots + InstallSnapshot

not done:
- membership changes
- read-index / lease reads
- `cmd/kvd` only starts a node and serves /healthz. transport and the state machine are next, when I get time

```
go test -race ./...
```

TODO: a partition/heal harness. the unit tests catch the obvious stuff, not the fun bugs.
