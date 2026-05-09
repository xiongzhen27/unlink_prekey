package service

import (
	"context"
	"log"
	"sync"
	"time"

	"unlink_prekey/model"
	"unlink_prekey/store"
)

var nowFunc = time.Now

// TaskManager 管理任务：MongoDB 持久化 + 内存中保留运行时状态
type TaskManager struct {
	store *store.MongoStore

	mu      sync.RWMutex
	running map[string]*model.Task // 仅保留运行中任务的 CancelFunc/Logger
}

func NewTaskManager(s *store.MongoStore) *TaskManager {
	return &TaskManager{
		store:   s,
		running: make(map[string]*model.Task),
	}
}

// Add 持久化任务到 MongoDB 并在内存中保存运行时引用
func (m *TaskManager) Add(task *model.Task) {
	doc := task.ToDoc()
	if err := m.store.InsertTask(context.Background(), &doc); err != nil {
		log.Printf("[TaskManager] insert task to mongo failed: %v", err)
	}

	m.mu.Lock()
	m.running[task.ID] = task
	m.mu.Unlock()
}

// GetRunning 获取内存中运行时的任务（有 CancelFunc）
func (m *TaskManager) GetRunning(id string) (*model.Task, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.running[id]
	return t, ok
}

// GetDoc 从 MongoDB 获取任务文档
func (m *TaskManager) GetDoc(id string) (*model.TaskDoc, error) {
	return m.store.GetTask(context.Background(), id)
}

// List 从 MongoDB 分页获取任务
func (m *TaskManager) List(page, pageSize int64) ([]model.TaskDoc, int64, error) {
	return m.store.ListTasks(context.Background(), page, pageSize)
}

// GetLogs 从 MongoDB 获取任务日志（按集群 ID 定位集合）
func (m *TaskManager) GetLogs(clusterID, taskID string) ([]model.TaskLogDoc, error) {
	return m.store.GetLogs(context.Background(), clusterID, taskID)
}

// AppendLog 写日志到 MongoDB（按集群 ID 定位集合）
func (m *TaskManager) AppendLog(clusterID, taskID string, level model.LogLevel, message string) {
	if err := m.store.AppendLog(context.Background(), clusterID, taskID, level, message); err != nil {
		log.Printf("[TaskManager] append log failed: task=%s err=%v", taskID, err)
	}
}

func (m *TaskManager) UpdateProgress(id string, scanned, deleted int64, node string) {
	if err := m.store.UpdateTaskProgress(context.Background(), id, scanned, deleted, node); err != nil {
		log.Printf("[TaskManager] update progress failed: task=%s err=%v", id, err)
	}
}

// SetStatusOnly 仅更新 MongoDB 中的状态（用于暂停/恢复，不移除内存引用）
func (m *TaskManager) SetStatusOnly(id string, status model.TaskStatus) {
	if err := m.store.UpdateTaskStatus(context.Background(), id, status, "", nil); err != nil {
		log.Printf("[TaskManager] set status failed: task=%s err=%v", id, err)
	}
}

func (m *TaskManager) SetStatus(id string, status model.TaskStatus, errMsg string) {
	var finishedAt *time.Time
	if status == model.StatusCompleted || status == model.StatusFailed || status == model.StatusCancelled {
		now := nowFunc()
		finishedAt = &now

		m.mu.Lock()
		delete(m.running, id)
		m.mu.Unlock()
	}

	if err := m.store.UpdateTaskStatus(context.Background(), id, status, errMsg, finishedAt); err != nil {
		log.Printf("[TaskManager] set status failed: task=%s err=%v", id, err)
	}
}
