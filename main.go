package main

import (
	"context"
	"embed"
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"unlink_prekey/config"
	"unlink_prekey/handler"
	"unlink_prekey/service"
	"unlink_prekey/store"
)

//go:embed static
var staticFS embed.FS

func main() {
	cfgPath := flag.String("config", "unlink_prekey.toml", "配置文件路径")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}
	mongoURI := cfg.Mongo.URI()
	log.Printf("config loaded: port=%d, mongo=%s:%d/%s", cfg.Server.Port, cfg.Mongo.Host, cfg.Mongo.Port, cfg.Mongo.Database)

	gin.SetMode(cfg.Server.Mode)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	mongoStore, err := store.NewMongoStore(ctx, mongoURI, cfg.Mongo.Database)
	if err != nil {
		log.Fatalf("connect to mongodb failed: %v", err)
	}
	defer mongoStore.Close(context.Background())
	log.Printf("mongodb connected: %s:%d/%s", cfg.Mongo.Host, cfg.Mongo.Port, cfg.Mongo.Database)

	taskMgr := service.NewTaskManager(mongoStore)
	redisSvc := service.NewRedisService(taskMgr)
	h := handler.NewHandler(redisSvc, taskMgr)

	r := gin.Default()

	r.GET("/health", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "ok"})
	})

	h.RegisterRoutes(r)

	r.GET("/", func(c *gin.Context) {
		data, err := staticFS.ReadFile("static/index.html")
		if err != nil {
			c.String(http.StatusInternalServerError, "failed to load page")
			return
		}
		c.Data(http.StatusOK, "text/html; charset=utf-8", data)
	})

	addr := fmt.Sprintf(":%d", cfg.Server.Port)
	log.Printf("server starting on %s", addr)
	if err := r.Run(addr); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
