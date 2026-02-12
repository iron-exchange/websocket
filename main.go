package main

import (
	_ "websocket/internal/packed"

	"github.com/gogf/gf/v2/os/gctx"

	"websocket/internal/cmd"
)

func main() {
	cmd.Main.Run(gctx.GetInitCtx())
}
