package internal

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"time"

	"common/config"
	"common/configmgr"
	"common/defines"
	cetcd "common/etcd"
	"common/gameid"
	mongoTask "common/task/mongo"
	"golib/etcd"
	"golib/gpool"
	gohttp "golib/http"
	mongodbmodule "golib/mongodb"
	"golib/node"
	"golib/queue"
	"golib/redis"
	"golib/utils"
	"golib/yamlcfg"
	"golib/zaplog"
	"socialserver/internal/dispatch"
	"socialserver/internal/handler"
	rankservice "socialserver/internal/rank"
	hrouter "socialserver/internal/router/http"
	rpcservice "socialserver/internal/router/rpc"

	"github.com/gin-gonic/gin"
)

type Server struct {
	GitCommitSha1 string
	CompileDate   string

	devopsStop func() // 停止 .devops.yaml 热加载监控
}

func (s *Server) Name() string {
	return defines.SocialServer.String()
}

func (s *Server) Run(closeChan chan struct{}) {
	gohttp.Main.Run()
	<-closeChan
}

func (s *Server) LoadConfig() {
	cfg, ok := yamlcfg.LoadYamlCfg()
	if !ok {
		zaplog.LoggerSugar.Fatalf("LoadConfig: failed to load YAML configuration file")
		return
	}

	config.Default.Game = cfg.Game
	config.Default.Cluster = cfg.Cluster
	config.Default.ModuleName = cfg.Module
	config.Default.ConfigDir = cfg.ConfigDir
	config.Default.HttpCfg = cfg.HttpCfg
	config.Default.RpcCfg = cfg.RpcCfg
	config.Default.LogCfg = cfg.LogCfg
	config.Default.PprofCfg = cfg.PprofCfg
	config.Default.EtcdCfg = buildEtcdConfig(cfg)

	redisCfg, err := buildRedisConfig(cfg)
	if err != nil {
		zaplog.LoggerSugar.Fatalf("LoadConfig: load redis config failed: %v", err)
		return
	}
	config.Default.RedisCfg = redisCfg
	zaplog.LoggerSugar.Infof("LoadConfig: loaded redis addresses %v", redisCfg.RedisAddrs)

	s.loadMongoConfig(cfg)

	zaplog.LoggerSugar.Infof("LoadConfig: configuration loaded successfully")
}

// buildEtcdConfig 由 yaml 配置构建 etcd 配置（启动加载与热加载比较共用）
func buildEtcdConfig(cfg *yamlcfg.YamlCfg) etcd.EtcdConfig {
	var ec etcd.EtcdConfig
	if len(cfg.Etcd) > 0 {
		etcdCfg := cfg.Etcd[0]
		ec.EndPoints = []string{etcdCfg.Host}
		ec.Username = etcdCfg.Username
		ec.Password = etcdCfg.Password
	}
	return ec
}

// buildRedisConfig 由 yaml 配置构建 redis 配置（启动加载与热加载比较共用）。
// 连接池显式调大：yamlcfg 默认值 PoolSize=10 对"每秒 tick × N 服务 + 全游戏玩家
// 写入/查询"的并发模型偏小，池满后 4s PoolTimeout 会直接表现为请求超时。
// MaxActive=0 表示不额外设上限（go-redis 以 PoolSize 为准）。
func buildRedisConfig(cfg *yamlcfg.YamlCfg) (redis.RedisConfig, error) {
	var rc redis.RedisConfig
	if cfg == nil {
		return rc, fmt.Errorf("cfg is nil")
	}
	if len(cfg.Redis) == 0 {
		return rc, fmt.Errorf("redis config is empty")
	}

	first := true
	for i, redisTmp := range cfg.Redis {
		if redisTmp.Host == "" {
			zaplog.LoggerSugar.Warnf("buildRedisConfig: redis[%d] host is empty, skipping", i)
			continue
		}
		redisHost := redisTmp.Host
		if redisTmp.Port > 0 {
			redisHost = fmt.Sprintf("%s:%d", redisTmp.Host, redisTmp.Port)
		}
		rc.RedisAddrs = append(rc.RedisAddrs, redisHost)
		if first {
			rc.RedisPasswd = redisTmp.Password
			rc.RedisDBIndex = redisTmp.Index
			first = false
		}
	}
	if len(rc.RedisAddrs) == 0 {
		return rc, fmt.Errorf("no valid redis address after parsing")
	}
	rc.RedisMaxIdle = 20
	rc.RedisMaxActive = 0
	rc.RedisPoolSize = 100
	return rc, nil
}

func (s *Server) loadMongoConfig(cfg *yamlcfg.YamlCfg) {
	config.Default.MongoCfg = cfg.MongoCfg
	zaplog.LoggerSugar.Infof("loadMongoConfig: database=%s", config.Default.MongoCfg.Database)
}

// startDevopsWatcher 监控 bin/.devops.yaml，变更后热加载动态配置项。
func (s *Server) startDevopsWatcher() {
	stop, err := yamlcfg.WatchYamlCfg(s.applyHotReloadConfig)
	if err != nil {
		zaplog.LoggerSugar.Warnf("startDevopsWatcher: %v", err)
		return
	}
	s.devopsStop = stop
}

// applyHotReloadConfig 应用 .devops.yaml 中允许热生效的字段。
// 只赋值运行时可生效的部分：rpc.server/client、logCfg.developMode、compression、
// sdk 等在启动时固化（rpc 客户端超时随连接建立固化、压缩/加密中间件启动时按
// Enabled 决定是否挂载、SDK 公钥目录启动时加载），
// 保持 config.Default 与"当前实际生效的配置"一致，不做整块结构体赋值。
// 连接/绑定类字段（game/cluster/module/configDir/lbs/redis/etcd/mongodb/http/metricsCfg/pprof）
// 修改后仅告警提示需重启，见 warnStaticFieldsIfChanged。
func (s *Server) applyHotReloadConfig(cfg *yamlcfg.YamlCfg) {
	config.Default.LogCfg.LogLevel = cfg.LogCfg.LogLevel
	config.Default.PlayerCfg = cfg.PlayerCfg
	config.Default.OrderCfg = cfg.OrderCfg
	config.Default.SwitchCfg = cfg.SwitchCfg
	config.Default.VersionCfg = cfg.VersionCfg
	zaplog.UpdateAllNamedLogLevels(cfg.LogCfg.LogLevel)

	zaplog.LoggerSugar.Infof("applyHotReloadConfig: 热生效 logCfg.logLevel(%s)/playerCfg/orderCfg/switchCfg/versionCfg",
		cfg.LogCfg.LogLevel)
	s.warnStaticFieldsIfChanged(cfg)
}

// warnStaticFieldsIfChanged 对比新配置与当前生效配置，启动时固化的字段被修改时告警提示需重启。
// 包括：连接/绑定类字段，以及热加载字段中启动时固化的子字段（rpc.server/client、logCfg.developMode、crypto、compression、sdk）。
func (s *Server) warnStaticFieldsIfChanged(cfg *yamlcfg.YamlCfg) {
	var changed []string
	if cfg.Game != config.Default.Game {
		changed = append(changed, "game")
	}
	if cfg.Cluster != config.Default.Cluster {
		changed = append(changed, "cluster")
	}
	if cfg.Module != config.Default.ModuleName {
		changed = append(changed, "module")
	}
	if cfg.ConfigDir != config.Default.ConfigDir {
		changed = append(changed, "configDir")
	}
	if !reflect.DeepEqual(cfg.LbsCfg, config.Default.LbsCfg) {
		changed = append(changed, "lbs")
	}
	if !reflect.DeepEqual(cfg.HttpCfg, config.Default.HttpCfg) {
		changed = append(changed, "http")
	}
	if !reflect.DeepEqual(cfg.PprofCfg, config.Default.PprofCfg) {
		changed = append(changed, "pprof")
	}
	if redisCfg, err := buildRedisConfig(cfg); err == nil && !reflect.DeepEqual(redisCfg, config.Default.RedisCfg) {
		changed = append(changed, "redis")
	}
	if etcdCfg := buildEtcdConfig(cfg); !reflect.DeepEqual(etcdCfg, config.Default.EtcdCfg) {
		changed = append(changed, "etcd")
	}
	if !reflect.DeepEqual(cfg.CryptoCfg, config.Default.CryptoCfg) {
		changed = append(changed, "crypto")
	}
	if !reflect.DeepEqual(cfg.CompressionCfg, config.Default.CompressionCfg) {
		changed = append(changed, "compression")
	}
	if !reflect.DeepEqual(cfg.MongoCfg, config.Default.MongoCfg) {
		changed = append(changed, "mongodb")
	}
	if !reflect.DeepEqual(cfg.RpcCfg.Server, config.Default.RpcCfg.Server) {
		changed = append(changed, "rpc.server")
	}
	if !reflect.DeepEqual(cfg.RpcCfg.Client, config.Default.RpcCfg.Client) {
		changed = append(changed, "rpc.client")
	}
	if !reflect.DeepEqual(cfg.SDKCfg, config.Default.SDKCfg) {
		changed = append(changed, "sdk")
	}
	if cfg.LogCfg.DevelopMode != config.Default.LogCfg.DevelopMode {
		changed = append(changed, "logCfg.developMode")
	}
	if len(changed) > 0 {
		zaplog.LoggerSugar.Warnf("applyHotReloadConfig: 以下字段已修改但需重启进程才能生效: %v", changed)
	}
}

func (s *Server) OnInit() {

	// 加载公共配置（向后兼容）
	if err := configmgr.LoadConfigs(config.Default.ConfigDir); err != nil {
		zaplog.LoggerSugar.Warnf("OnInit: load base configs failed: %v", err)
	} else {
		zaplog.LoggerSugar.Infof("OnInit: base configs loaded from %s", config.Default.ConfigDir)
	}

	// watch 公共配置目录下文件内容变化
	if err := configmgr.Global.StartWatch(); err != nil {
		zaplog.LoggerSugar.Warnf("OnInit: start config watcher failed: %v", err)
	}

	// watch bin/.devops.yaml，热加载动态配置项
	s.startDevopsWatcher()

	// redis初始化
	redis.InitMainRedis(&config.Default.RedisCfg)
	zaplog.LoggerSugar.Infof("OnInit: Redis initialized")

	//mongodb初始化
	if err := mongodbmodule.Init(&config.Default.MongoCfg); err != nil {
		zaplog.LoggerSugar.Fatalf("OnInit: MongoDB init failed: %v", err)
	}
	zaplog.LoggerSugar.Infof("OnInit: MongoDB initialized")

	// 加载游戏注册表（与 GameServer 统一）：只有已注册的游戏才初始化对应排行榜库。
	config.LoadRegistryWithCache(mongodbmodule.Main.TakeSession(), redis.Main, config.Default.MongoCfg.Database)

	// 为每个已注册的游戏加载专属配置目录
	if registry := config.GetGameRegistry(); registry != nil {
		for _, def := range registry.All() {
			s.loadGameConfigFiles(def.GameId)
		}
	}

	//队列初始化
	if err := queue.InitQueues(); err != nil {
		zaplog.LoggerSugar.Fatalf("OnInit: init queues failed: %v", err)
	}
	mongoTask.Init(mongodbmodule.Main.TakeSession(), config.Default.MongoCfg.Database)

	// MongoDB 重连成功后重置 mongo 写队列的断路器：断路器熔断期间积压的任务
	// 会在连接恢复后立即放行重试，无需再等 30s 半开探测周期。
	mongodbmodule.Main.SetOnReconnect(func() {
		q, ok := queue.GlobalQueueManager.GetQueue(queue.MongoWriteQueue)
		if !ok {
			return
		}
		if aq, ok := q.(*queue.AsyncQueue); ok {
			zaplog.LoggerSugar.Infof("OnReconnect: MongoDB reconnected, reset circuit breaker of queue %s", queue.MongoWriteQueue)
			aq.ResetCircuitBreaker()
		}
	})

	// 协程池初始化
	gpool.Global = gpool.New(defines.SocialServer.String(), 32, 5120)

	if err := rankservice.InitGlobalManager(redis.Main, config.Default.MongoCfg.Database); err != nil {
		zaplog.LoggerSugar.Fatalf("init rank manager failed: %v", err)
	}
	// 排行榜 MongoDB 按 gameId 分库：统一规则 Database+gameId（与 GameServer 的 GameDatabaseName 一致）。
	rankservice.GetGlobalManager().SetDBResolver(func(gameId int32) string {
		return config.GameDatabaseName(gameid.GameId(gameId))
	})

	// 只为已注册的游戏创建对应数据库索引，避免在全局默认库中生成排行榜集合。
	var gameIds []int32
	if registry := config.GetGameRegistry(); registry != nil {
		for _, def := range registry.All() {
			gameIds = append(gameIds, def.GameId.Int32())
		}
	}
	if len(gameIds) > 0 {
		rankservice.GetGlobalManager().EnsureIndexesForGames(gameIds)
	}

	// 在注入 dbResolver 之后再启动首次同步和后台循环，防止默认库中的旧配置被误恢复，
	// 并在 warmUp backfill 路径中把积分数据写入错误的数据库。
	rankservice.GetGlobalManager().Start()

	// 监听游戏注册表变更：实时 Redis Pub/Sub + 5 分钟轮询兜底
	config.WatchGameRegistryChanges(redis.Main, mongodbmodule.Main.TakeSession(), config.Default.MongoCfg.Database,
		func(gid gameid.GameId) {
			// 新增游戏：加载本地配置，并补充排行榜索引
			s.loadGameConfigFiles(gid)
			rankservice.GetGlobalManager().EnsureIndexesForGames([]int32{gid.Int32()})
		},
		func(gid gameid.GameId) {
			// 删除游戏：卸载本地配置
			configmgr.UnloadGameConfigs(gid)
		},
	)

	// 节点信息初始化+etcd注册
	s.initServerNodeInfo()
	cetcd.InitAndWatchServerType(false, defines.SocialServer.String())

	// 接口注册
	if err := handler.RegisterAll(dispatch.Main); err != nil {
		zaplog.LoggerSugar.Fatalf("OnInit: register handlers failed: %v", err)
	}

	// rpc初始化
	rpcservice.InitAllRPC()

	// 初始化https
	s.initHTTPServer()

	cetcd.RefreshNodeStateInNormal()

	zaplog.LoggerSugar.Infof("socialserver init complete, commitId:%s, compileDate:%s", s.GitCommitSha1, s.CompileDate)
}

func (s *Server) OnClose() {
	// 立即从 etcd 吊销 lease，使负载均衡器不再路由新请求到本节点。
	// 必须第一步，否则 gRPC/HTTP 停后节点仍在注册表中，调用方会拿到 connection refused。
	cetcd.Close()

	if e := gohttp.Main.Close(); e != nil {
		zaplog.LoggerSugar.Error("http server close err:", e)
	}
	rpcservice.Close()

	// 停止所有游戏的配置文件监控，再停止公共监控
	configmgr.StopAllGameWatches()
	if configmgr.IsWatching() {
		configmgr.StopWatch()
	}

	// 停止 .devops.yaml 热加载监控
	if s.devopsStop != nil {
		s.devopsStop()
		s.devopsStop = nil
	}

	if manager := rankservice.GetGlobalManager(); manager != nil {
		manager.Close()
	}
	if gpool.Global != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if e := gpool.Global.Close(closeCtx); e != nil {
			zaplog.LoggerSugar.Error("gpool close err:", e)
		}
		cancel()
	}
	if e := queue.Shutdown(); e != nil {
		zaplog.LoggerSugar.Error("queue shutdown err:", e)
	}
	if redis.Main != nil {
		if e := redis.Main.Close(); e != nil {
			zaplog.LoggerSugar.Error("redis close err:", e)
		}
	}
	if mongodbmodule.Main != nil {
		if e := mongodbmodule.Main.Stop(); e != nil {
			zaplog.LoggerSugar.Error("mongodb close err:", e)
		}
	}
}

func (s *Server) loadGameConfigFiles(gid gameid.GameId) {
	gameConfigDir := filepath.Join(config.Default.ConfigDir, gid.String())
	if err := configmgr.LoadGameConfigs(gid, gameConfigDir); err != nil {
		zaplog.LoggerSugar.Warnf("OnInit: load game configs failed for gameId=%d, err=%v", gid, err)
	} else {
		zaplog.LoggerSugar.Infof("OnInit: loaded game configs for gameId=%d from %s", gid, gameConfigDir)
	}
}

func (s *Server) initHTTPServer() {
	gin.SetMode(gin.ReleaseMode)
	gohttp.InitMainServer(config.Default.HttpCfg)
	hrouter.InitRouter(gohttp.Main.Engine)
	zaplog.LoggerSugar.Infof("initHTTPServer: HTTP server initialized on %s", config.Default.HttpCfg.HttpListenAddr)
}

func (s *Server) initServerNodeInfo() {
	rpcAddr, err := utils.GenerateRegServerAddr(config.Default.RpcCfg.Server.Address)
	if err != nil {
		zaplog.LoggerSugar.Fatalf("initServerNodeInfo: failed to generate rpc addr, err: %v", err)
		panic(err)
	}

	node.InitWithGame(
		config.Default.Cluster,
		rpcAddr,
		rpcAddr,
		defines.SocialServer.String(),
		node.ServiceState_Normal,
		"",
		s.GitCommitSha1,
		s.CompileDate,
		config.Default.Game,
	)

	zaplog.LoggerSugar.Infof("initServerNodeInfo: node initialized, cluster=%s, game=%s, addr=%s, type=%s", config.Default.Cluster, config.Default.Game, rpcAddr, defines.SocialServer.String())
}
