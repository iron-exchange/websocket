package cmd

import (
	"context"

	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/net/ghttp"
	"github.com/gogf/gf/v2/os/gcmd"

	"websocket/internal/config"
	"websocket/internal/controller/hello"
	appKafka "websocket/internal/kafka"
	"websocket/internal/ws"
)

var (
	Main = gcmd.Command{
		Name:  "main",
		Usage: "main",
		Brief: "start http server",
		Func: func(ctx context.Context, parser *gcmd.Parser) (err error) {
			cfg := config.Load(ctx)
			hub := ws.NewHub()

			s := g.Server()
			s.Group("/", func(group *ghttp.RouterGroup) {
				group.Middleware(ghttp.MiddlewareHandlerResponse)
				group.Bind(hello.NewV1())
				group.GET(cfg.Websocket.Path, ws.Handler(hub))
			})

			consumer, err := appKafka.NewConsumer(ctx, cfg.Kafka)
			if err != nil {
				return err
			}

			go func() {
				if err := consumer.Run(ctx, hub.Broadcast); err != nil && ctx.Err() == nil {
					g.Log().Warningf(ctx, "kafka consumer stopped: %v", err)
				}
			}()

			s.Run()
			return nil
		},
	}
)
