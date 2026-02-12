package ws

import (
	"net/http"

	"github.com/gogf/gf/v2/net/ghttp"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true // adjust if origin checks are needed
	},
}

// Handler upgrades HTTP to websocket and registers the connection.
func Handler(hub *Hub) ghttp.HandlerFunc {
	return func(r *ghttp.Request) {
		wsConn, err := upgrader.Upgrade(r.Response.Writer, r.Request, nil)
		if err != nil {
			r.Response.WriteStatus(http.StatusBadRequest, err.Error())
			return
		}
		_ = NewConn(wsConn, hub)
	}
}
