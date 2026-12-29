# stage_prod

`SOURCE_SHA` names the commit of this repository that our server runs, or is about to run. A push that changes it builds the static x86_64 `rbitcoin-node` and `rbitcoin-cli` of exactly that commit (workflow `build-prod`) and keeps them as an artifact of the run.

Before the change: `ci` is green on that commit, and `consensus-spec` was started by hand on its branch and passed. The build refuses a commit without that run.

`git log SOURCE_SHA` lists every version that was built for the server.
