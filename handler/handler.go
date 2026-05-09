package handler

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"unlink_prekey/model"
	"unlink_prekey/service"
)

type Handler struct {
	redisSvc *service.RedisService
	taskMgr  *service.TaskManager
}

func NewHandler(redisSvc *service.RedisService, taskMgr *service.TaskManager) *Handler {
	return &Handler{redisSvc: redisSvc, taskMgr: taskMgr}
}

func (h *Handler) RegisterRoutes(r *gin.Engine) {
	v1 := r.Group("/api/v1/redis")
	{
		v1.POST("/unlink-keys", h.UnlinkKeys)
		v1.GET("/tasks", h.ListTasks)
		v1.GET("/tasks/:id", h.GetTask)
		v1.GET("/tasks/:id/logs", h.GetTaskLogs)
		v1.PUT("/tasks/:id/pause", h.PauseTask)
		v1.PUT("/tasks/:id/resume", h.ResumeTask)
		v1.DELETE("/tasks/:id", h.CancelTask)
	}
}

// UnlinkKeys 提交批量删除前缀 key 任务
func (h *Handler) UnlinkKeys(c *gin.Context) {
	var req model.UnlinkRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "参数校验失败: " + err.Error(),
		})
		return
	}

	if req.Mode == model.ModeStandalone && len(req.Addresses) != 1 {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "standalone 模式仅支持一个地址",
		})
		return
	}

	// pattern 防呆：禁止纯通配符，去掉所有 * 和 ? 后必须有实际字符
	stripped := strings.NewReplacer("*", "", "?", "").Replace(req.Pattern)
	if strings.TrimSpace(stripped) == "" {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "匹配模式不安全：不允许使用纯通配符（如 *），请指定前缀或关键词，例如 aaa* 或 *aaa*",
		})
		return
	}

	if req.BatchSize != 0 && (req.BatchSize < 10 || req.BatchSize > 10000) {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "batch_size 范围: 10-10000",
		})
		return
	}

	if req.ScanIntervalMs != 0 && (req.ScanIntervalMs < 10 || req.ScanIntervalMs > 5000) {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "scan_interval_ms 范围: 10-5000",
		})
		return
	}

	task := h.redisSvc.SubmitUnlinkTask(req)
	doc := task.ToDoc()
	c.JSON(http.StatusAccepted, model.APIResponse{
		Code:    http.StatusAccepted,
		Message: "任务已提交",
		Data:    model.DocToResponse(doc),
	})
}

// ListTasks 从 MongoDB 分页查询任务列表
func (h *Handler) ListTasks(c *gin.Context) {
	page, _ := strconv.ParseInt(c.DefaultQuery("page", "1"), 10, 64)
	pageSize, _ := strconv.ParseInt(c.DefaultQuery("page_size", "10"), 10, 64)
	if page < 1 {
		page = 1
	}
	allowedSizes := map[int64]bool{10: true, 50: true, 100: true}
	if !allowedSizes[pageSize] {
		pageSize = 10
	}

	docs, total, err := h.taskMgr.List(page, pageSize)
	if err != nil {
		c.JSON(http.StatusInternalServerError, model.APIResponse{
			Code:    http.StatusInternalServerError,
			Message: "查询任务列表失败: " + err.Error(),
		})
		return
	}
	tasks := make([]model.TaskResponse, 0, len(docs))
	for _, d := range docs {
		tasks = append(tasks, model.DocToResponse(d))
	}
	c.JSON(http.StatusOK, model.APIResponse{
		Code:    http.StatusOK,
		Message: "success",
		Data: model.PagedTaskResponse{
			Tasks:    tasks,
			Total:    total,
			Page:     page,
			PageSize: pageSize,
		},
	})
}

// GetTask 从 MongoDB 查询单个任务详情
func (h *Handler) GetTask(c *gin.Context) {
	id := c.Param("id")
	doc, err := h.taskMgr.GetDoc(id)
	if err != nil {
		c.JSON(http.StatusNotFound, model.APIResponse{
			Code:    http.StatusNotFound,
			Message: "任务不存在",
		})
		return
	}
	c.JSON(http.StatusOK, model.APIResponse{
		Code:    http.StatusOK,
		Message: "success",
		Data:    model.DocToResponse(*doc),
	})
}

// GetTaskLogs 从 MongoDB 获取任务执行日志
func (h *Handler) GetTaskLogs(c *gin.Context) {
	id := c.Param("id")
	doc, err := h.taskMgr.GetDoc(id)
	if err != nil {
		c.JSON(http.StatusNotFound, model.APIResponse{
			Code:    http.StatusNotFound,
			Message: "任务不存在",
		})
		return
	}
	logs, err := h.taskMgr.GetLogs(doc.ClusterID, id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, model.APIResponse{
			Code:    http.StatusInternalServerError,
			Message: "获取日志失败: " + err.Error(),
		})
		return
	}
	c.JSON(http.StatusOK, model.APIResponse{
		Code:    http.StatusOK,
		Message: "success",
		Data:    logs,
	})
}

// PauseTask 暂停运行中的任务
func (h *Handler) PauseTask(c *gin.Context) {
	id := c.Param("id")
	task, ok := h.taskMgr.GetRunning(id)
	if !ok {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "任务不在运行中（可能已完成或服务已重启）",
		})
		return
	}

	if task.PauseCtrl.IsPaused() {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "任务已处于暂停状态",
		})
		return
	}

	task.PauseCtrl.Pause()
	task.Logger.Info("任务已暂停")
	h.taskMgr.SetStatusOnly(id, model.StatusPaused)
	c.JSON(http.StatusOK, model.APIResponse{
		Code:    http.StatusOK,
		Message: "任务已暂停",
	})
}

// ResumeTask 恢复暂停的任务
func (h *Handler) ResumeTask(c *gin.Context) {
	id := c.Param("id")
	task, ok := h.taskMgr.GetRunning(id)
	if !ok {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "任务不在运行中（可能已完成或服务已重启）",
		})
		return
	}

	if !task.PauseCtrl.IsPaused() {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "任务未暂停，无需恢复",
		})
		return
	}

	task.PauseCtrl.Resume()
	task.Logger.Info("任务已恢复")
	h.taskMgr.SetStatusOnly(id, model.StatusRunning)
	c.JSON(http.StatusOK, model.APIResponse{
		Code:    http.StatusOK,
		Message: "任务已恢复",
	})
}

// CancelTask 取消任务
func (h *Handler) CancelTask(c *gin.Context) {
	id := c.Param("id")

	task, ok := h.taskMgr.GetRunning(id)
	if ok {
		// 如果暂停中，先恢复再取消，让 goroutine 退出
		if task.PauseCtrl.IsPaused() {
			task.PauseCtrl.Resume()
		}
		if task.CancelFunc != nil {
			task.CancelFunc()
		}
		c.JSON(http.StatusOK, model.APIResponse{
			Code:    http.StatusOK,
			Message: "取消请求已发送",
		})
		return
	}

	doc, err := h.taskMgr.GetDoc(id)
	if err != nil {
		c.JSON(http.StatusNotFound, model.APIResponse{
			Code:    http.StatusNotFound,
			Message: "任务不存在",
		})
		return
	}

	if doc.Status != model.StatusRunning && doc.Status != model.StatusPaused {
		c.JSON(http.StatusBadRequest, model.APIResponse{
			Code:    http.StatusBadRequest,
			Message: "只能取消运行中或暂停中的任务，当前状态: " + string(doc.Status),
		})
		return
	}

	h.taskMgr.SetStatus(id, model.StatusCancelled, "服务重启后标记取消（原执行进程已终止）")
	c.JSON(http.StatusOK, model.APIResponse{
		Code:    http.StatusOK,
		Message: "任务已标记为取消（原执行进程已随服务重启终止）",
	})
}
