package service

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"unlink_prekey/model"
)

const (
	defaultBatchSize      = 100
	defaultScanIntervalMs = 100
)

type RedisService struct {
	taskMgr *TaskManager
}

func NewRedisService(taskMgr *TaskManager) *RedisService {
	return &RedisService{taskMgr: taskMgr}
}

// SubmitUnlinkTask 提交一个异步 UNLINK 任务
func (s *RedisService) SubmitUnlinkTask(req model.UnlinkRequest) *model.Task {
	if req.BatchSize <= 0 {
		req.BatchSize = defaultBatchSize
	}
	if req.ScanIntervalMs <= 0 {
		req.ScanIntervalMs = defaultScanIntervalMs
	}

	ctx, cancel := context.WithCancel(context.Background())
	taskID := uuid.New().String()
	logger := model.NewTaskLogger(req.ClusterID, taskID, s.taskMgr.AppendLog)

	task := &model.Task{
		ID:         taskID,
		Request:    req,
		Status:     model.StatusRunning,
		StartedAt:  time.Now(),
		CancelFunc: cancel,
		Logger:     logger,
		PauseCtrl:  model.NewPauseCtrl(),
	}
	s.taskMgr.Add(task)

	logger.Info(fmt.Sprintf("任务已创建 | 集群ID: %s | 模式: %s | 匹配模式: %s | DryRun: %v",
		req.ClusterID, req.Mode, req.Pattern, req.DryRun))

	go s.executeTask(ctx, task)
	return task
}

func (s *RedisService) executeTask(ctx context.Context, task *model.Task) {
	req := task.Request
	logger := task.Logger
	var err error

	switch req.Mode {
	case model.ModeStandalone:
		logger.Info("执行模式: 主备/单机 (standalone)")
		err = s.unlinkStandalone(ctx, task)
	case model.ModeCluster:
		logger.Info("执行模式: 分片集群 (cluster)")
		err = s.unlinkCluster(ctx, task)
	default:
		err = fmt.Errorf("unsupported mode: %s", req.Mode)
	}

	if err != nil {
		if ctx.Err() == context.Canceled {
			logger.Warn("任务已被用户取消")
			s.taskMgr.SetStatus(task.ID, model.StatusCancelled, "task cancelled by user")
		} else {
			logger.Error(fmt.Sprintf("任务执行失败: %s", err.Error()))
			s.taskMgr.SetStatus(task.ID, model.StatusFailed, err.Error())
		}
		return
	}

	logger.Info(fmt.Sprintf("任务执行完成 | 共扫描 %d 个key | 删除 %d 个key",
		task.Progress.ScannedKeys, task.Progress.DeletedKeys))
	s.taskMgr.SetStatus(task.ID, model.StatusCompleted, "")
}

func (s *RedisService) unlinkStandalone(ctx context.Context, task *model.Task) error {
	req := task.Request
	logger := task.Logger
	addr := req.Addresses[0]
	logger.Info(fmt.Sprintf("正在连接 Redis: %s", addr))

	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: req.Password,
		DB:       req.DB,
	})
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("connect to %s failed: %w", addr, err)
	}
	logger.Info(fmt.Sprintf("连接成功: %s", addr))

	return s.scanAndUnlink(ctx, task, rdb, addr)
}

func (s *RedisService) unlinkCluster(ctx context.Context, task *model.Task) error {
	req := task.Request
	logger := task.Logger
	logger.Info(fmt.Sprintf("正在连接集群, 种子节点: %v", req.Addresses))

	clusterClient := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    req.Addresses,
		Password: req.Password,
	})
	defer clusterClient.Close()

	if err := clusterClient.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("connect to cluster failed: %w", err)
	}
	logger.Info("集群连接成功")

	masters, err := s.getClusterMasters(ctx, clusterClient)
	if err != nil {
		return fmt.Errorf("get cluster masters failed: %w", err)
	}
	logger.Info(fmt.Sprintf("发现 %d 个 master 节点: %v", len(masters), masters))

	for i, masterAddr := range masters {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		logger.Info(fmt.Sprintf("[%d/%d] 开始处理节点: %s", i+1, len(masters), masterAddr))
		nodeClient := redis.NewClient(&redis.Options{
			Addr:     masterAddr,
			Password: req.Password,
		})

		if err := s.scanAndUnlink(ctx, task, nodeClient, masterAddr); err != nil {
			nodeClient.Close()
			return fmt.Errorf("node %s: %w", masterAddr, err)
		}
		nodeClient.Close()
		logger.Info(fmt.Sprintf("[%d/%d] 节点 %s 处理完成", i+1, len(masters), masterAddr))
	}

	return nil
}

func (s *RedisService) getClusterMasters(ctx context.Context, client *redis.ClusterClient) ([]string, error) {
	slots, err := client.ClusterSlots(ctx).Result()
	if err != nil {
		return nil, err
	}

	seen := make(map[string]bool)
	var masters []string
	for _, slot := range slots {
		if len(slot.Nodes) > 0 {
			addr := slot.Nodes[0].Addr
			if !seen[addr] {
				seen[addr] = true
				masters = append(masters, addr)
			}
		}
	}
	return masters, nil
}

func (s *RedisService) scanAndUnlink(ctx context.Context, task *model.Task, rdb redis.Cmdable, nodeAddr string) error {
	req := task.Request
	logger := task.Logger
	pc := task.PauseCtrl
	var cursor uint64
	var totalScanned, totalDeleted int64
	scanInterval := time.Duration(req.ScanIntervalMs) * time.Millisecond
	round := 0

	for {
		// 检查取消
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// 检查暂停：如果暂停则阻塞，直到恢复或被取消
		if pc.WaitIfPaused(ctx) {
			return ctx.Err()
		}

		keys, nextCursor, err := rdb.Scan(ctx, cursor, req.Pattern, req.BatchSize).Result()
		if err != nil {
			return fmt.Errorf("scan failed: %w", err)
		}

		round++
		atomic.AddInt64(&totalScanned, int64(len(keys)))

		if len(keys) > 0 {
			if req.DryRun {
				logger.Info(fmt.Sprintf("[%s] DryRun 第%d轮 | 匹配到 %d 个key (不实际删除)", nodeAddr, round, len(keys)))
				atomic.AddInt64(&totalDeleted, int64(len(keys)))
			} else if req.Mode == model.ModeCluster {
				var deleted int64
				for _, key := range keys {
					n, err := rdb.Unlink(ctx, key).Result()
					if err != nil {
						logger.Warn(fmt.Sprintf("[%s] UNLINK key=%s 失败: %s", nodeAddr, key, err.Error()))
						continue
					}
					deleted += n
				}
				atomic.AddInt64(&totalDeleted, deleted)
				logger.Info(fmt.Sprintf("[%s] 第%d轮 | UNLINK 删除 %d 个key", nodeAddr, round, deleted))
			} else {
				result, err := rdb.Unlink(ctx, keys...).Result()
				if err != nil {
					return fmt.Errorf("unlink failed: %w", err)
				}
				atomic.AddInt64(&totalDeleted, result)
				logger.Info(fmt.Sprintf("[%s] 第%d轮 | UNLINK 删除 %d 个key", nodeAddr, round, result))
			}
		}

		task.Progress.ScannedKeys = totalScanned
		task.Progress.DeletedKeys = totalDeleted
		task.Progress.CurrentNode = nodeAddr
		s.taskMgr.UpdateProgress(task.ID, totalScanned, totalDeleted, nodeAddr)

		if nextCursor == 0 {
			logger.Info(fmt.Sprintf("[%s] SCAN 完成 | 共 %d 轮 | 扫描 %d | 删除 %d",
				nodeAddr, round, totalScanned, totalDeleted))
			break
		}
		cursor = nextCursor

		time.Sleep(scanInterval)
	}

	return nil
}
