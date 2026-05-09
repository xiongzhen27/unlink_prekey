package model

import (
	"sync"
	"time"
)

// RedisMode Redis 集群模式
type RedisMode string

const (
	ModeStandalone RedisMode = "standalone"
	ModeCluster    RedisMode = "cluster"
)

// TaskStatus 任务状态
type TaskStatus string

const (
	StatusPending   TaskStatus = "pending"
	StatusRunning   TaskStatus = "running"
	StatusPaused    TaskStatus = "paused"
	StatusCompleted TaskStatus = "completed"
	StatusFailed    TaskStatus = "failed"
	StatusCancelled TaskStatus = "cancelled"
)

// LogLevel 日志级别
type LogLevel string

const (
	LogInfo  LogLevel = "INFO"
	LogWarn  LogLevel = "WARN"
	LogError LogLevel = "ERROR"
)

// UnlinkRequest 删除请求（API 入参）
type UnlinkRequest struct {
	ClusterID      string    `json:"cluster_id" bson:"cluster_id" binding:"required"`
	Mode           RedisMode `json:"mode" bson:"mode" binding:"required,oneof=standalone cluster"`
	Addresses      []string  `json:"addresses" bson:"addresses" binding:"required,min=1"`
	Password       string    `json:"password" bson:"password"`
	DB             int       `json:"db" bson:"db"`
	Pattern        string    `json:"pattern" bson:"pattern" binding:"required"`
	BatchSize      int64     `json:"batch_size" bson:"batch_size"`
	ScanIntervalMs int       `json:"scan_interval_ms" bson:"scan_interval_ms"`
	DryRun         bool      `json:"dry_run" bson:"dry_run"`
}

// TaskProgress 任务进度
type TaskProgress struct {
	ScannedKeys int64  `json:"scanned_keys" bson:"scanned_keys"`
	DeletedKeys int64  `json:"deleted_keys" bson:"deleted_keys"`
	CurrentNode string `json:"current_node" bson:"current_node"`
}

// TaskDoc MongoDB 任务文档
type TaskDoc struct {
	ID             string       `json:"task_id" bson:"_id"`
	ClusterID      string       `json:"cluster_id" bson:"cluster_id"`
	Mode           RedisMode    `json:"mode" bson:"mode"`
	Addresses      []string     `json:"addresses" bson:"addresses"`
	Password       string       `json:"-" bson:"password"`
	DB             int          `json:"db" bson:"db"`
	Pattern        string       `json:"pattern" bson:"pattern"`
	BatchSize      int64        `json:"batch_size" bson:"batch_size"`
	ScanIntervalMs int          `json:"scan_interval_ms" bson:"scan_interval_ms"`
	DryRun         bool         `json:"dry_run" bson:"dry_run"`
	Status         TaskStatus   `json:"status" bson:"status"`
	Progress       TaskProgress `json:"progress" bson:"progress"`
	StartedAt      time.Time    `json:"started_at" bson:"started_at"`
	FinishedAt     *time.Time   `json:"finished_at,omitempty" bson:"finished_at,omitempty"`
	Error          string       `json:"error,omitempty" bson:"error,omitempty"`
}

// TaskLogDoc MongoDB 日志文档
type TaskLogDoc struct {
	TaskID  string    `json:"task_id" bson:"task_id"`
	Time    time.Time `json:"time" bson:"time"`
	Level   LogLevel  `json:"level" bson:"level"`
	Message string    `json:"message" bson:"message"`
}

// PauseCtrl 暂停/恢复控制器
type PauseCtrl struct {
	mu     sync.Mutex
	paused bool
	ch     chan struct{} // 恢复信号
}

func NewPauseCtrl() *PauseCtrl {
	return &PauseCtrl{ch: make(chan struct{}, 1)}
}

// Pause 暂停任务
func (p *PauseCtrl) Pause() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.paused = true
}

// Resume 恢复任务
func (p *PauseCtrl) Resume() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.paused {
		p.paused = false
		select {
		case p.ch <- struct{}{}:
		default:
		}
	}
}

// IsPaused 是否暂停中
func (p *PauseCtrl) IsPaused() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.paused
}

// WaitIfPaused 如果暂停，阻塞等待恢复或 ctx 取消；返回 true 表示被取消
func (p *PauseCtrl) WaitIfPaused(ctx interface{ Done() <-chan struct{} }) bool {
	p.mu.Lock()
	paused := p.paused
	p.mu.Unlock()
	if !paused {
		return false
	}
	select {
	case <-p.ch:
		return false
	case <-ctx.Done():
		return true
	}
}

// Task 运行时任务
type Task struct {
	ID         string
	Request    UnlinkRequest
	Status     TaskStatus
	Progress   TaskProgress
	StartedAt  time.Time
	CancelFunc func()
	Logger     *TaskLogger
	PauseCtrl  *PauseCtrl
}

// TaskLogger 写日志到 MongoDB 的适配器
type TaskLogger struct {
	clusterID string
	taskID    string
	appendFn  func(clusterID, taskID string, level LogLevel, message string)
}

func NewTaskLogger(clusterID, taskID string, appendFn func(string, string, LogLevel, string)) *TaskLogger {
	return &TaskLogger{clusterID: clusterID, taskID: taskID, appendFn: appendFn}
}

func (l *TaskLogger) Info(msg string)  { l.appendFn(l.clusterID, l.taskID, LogInfo, msg) }
func (l *TaskLogger) Warn(msg string)  { l.appendFn(l.clusterID, l.taskID, LogWarn, msg) }
func (l *TaskLogger) Error(msg string) { l.appendFn(l.clusterID, l.taskID, LogError, msg) }

// ToDoc 从运行时 Task 转为 MongoDB 文档
func (t *Task) ToDoc() TaskDoc {
	return TaskDoc{
		ID:             t.ID,
		ClusterID:      t.Request.ClusterID,
		Mode:           t.Request.Mode,
		Addresses:      t.Request.Addresses,
		Password:       t.Request.Password,
		DB:             t.Request.DB,
		Pattern:        t.Request.Pattern,
		BatchSize:      t.Request.BatchSize,
		ScanIntervalMs: t.Request.ScanIntervalMs,
		DryRun:         t.Request.DryRun,
		Status:         t.Status,
		Progress:       t.Progress,
		StartedAt:      t.StartedAt,
	}
}

// TaskResponse API 响应
type TaskResponse struct {
	ID         string       `json:"task_id"`
	ClusterID  string       `json:"cluster_id"`
	Status     TaskStatus   `json:"status"`
	Progress   TaskProgress `json:"progress"`
	Pattern    string       `json:"pattern"`
	Mode       RedisMode    `json:"mode"`
	Addresses  []string     `json:"addresses"`
	DryRun     bool         `json:"dry_run"`
	StartedAt  time.Time    `json:"started_at"`
	FinishedAt *time.Time   `json:"finished_at,omitempty"`
	Error      string       `json:"error,omitempty"`
}

func DocToResponse(d TaskDoc) TaskResponse {
	return TaskResponse{
		ID:         d.ID,
		ClusterID:  d.ClusterID,
		Status:     d.Status,
		Progress:   d.Progress,
		Pattern:    d.Pattern,
		Mode:       d.Mode,
		Addresses:  d.Addresses,
		DryRun:     d.DryRun,
		StartedAt:  d.StartedAt,
		FinishedAt: d.FinishedAt,
		Error:      d.Error,
	}
}

// PagedTaskResponse 分页任务列表响应
type PagedTaskResponse struct {
	Tasks    []TaskResponse `json:"tasks"`
	Total    int64          `json:"total"`
	Page     int64          `json:"page"`
	PageSize int64          `json:"page_size"`
}

// APIResponse 统一响应
type APIResponse struct {
	Code    int         `json:"code"`
	Message string      `json:"message"`
	Data    interface{} `json:"data,omitempty"`
}
