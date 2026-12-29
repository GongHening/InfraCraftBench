The F2 application's vendored dependencies are shared with the S11 runtime builder.
This directory supplies the listener and dynamic message packages used only by the simulator
daemon and evaluator CLI. The upstream module archive checksums match the F2 daemon's
`go.sum`: `golang.org/x/net v0.57.0 h1:K5+3DljvIuDG9/Jv9rvyMywYNFCQ9RSUY6OOTTkT+tE=`
and `google.golang.org/protobuf v1.36.12 h1:pJOKDDOyeXErUroCihFAd5LQuwXBSpVnKGrj5o/fwxc=`.
Each package is the unchanged production Go source of its verified module.
