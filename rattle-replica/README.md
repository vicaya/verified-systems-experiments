# The replica core, in Rattle

A port of [`verus-tokio-demo/src/replica.rs`](../verus-tokio-demo/src/replica.rs) to [Rattle](https://github.com/anthropics/rattle), with the same contracts.

| File | What it holds |
|---|---|
| `src/lib.rt` | The state machine and its contracts |
| `src/tests.rt` | Tests |
| `specs/Lib.antt` | The definitions that the contracts cite. Read this to know what is proved. |
| `proofs/Lib.antt` | The proofs, which needn't be trusted |
| `app/` | A small program that uses the crate. Rattle only gives a verdict for a program. |

`step` and `recover` are also proved never to panic and always to end, which the Verus version doesn't claim. Running out of memory or stack can still abort.

## Checking it

You need x86-64 Linux with AVX2, [Bazelisk](https://bazel.build/install/bazelisk) as `bazel`, and a Rattle compiler that you have [built from source](https://github.com/anthropics/rattle/blob/main/rattle/README.md#building-from-source). We used commit `3237c1496bb7566637d2bacf51c67d8c984d4e56`.

`MODULE.bazel` expects Rattle's repository beside this folder. Either clone it there, or change the path:

```
verified-systems-experiments/
├── rattle/            the clone, with the compiler at rattle/rattle/build/rattle
└── rattle-replica/
```

Then, from this folder:

```sh
bazel build //:replica //app:app
bazel test //:replica_test
```

The first build also checks Rattle's standard library, which takes a few minutes.
