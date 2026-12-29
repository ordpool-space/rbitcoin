# stage_prod

`SOURCE_SHA` names the commit of this repository that our server runs, or is about to run. A push that changes it builds the static `rbitcoin-node` and `rbitcoin-cli` of exactly that commit (workflow `build-prod`) and keeps them as artifacts of the run: x86_64 for the server, aarch64 for the regtest suites on ARM machines.

Before the change: `ci` is green on that commit, and `consensus-spec` was started by hand on its branch and passed. The build refuses a commit without that run.

`git log SOURCE_SHA` lists every version that was built for the server.
