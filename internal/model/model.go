package model

import "time"

// Job 是 reminder 自己数据库中的排程索引，保存 ZSet member 原文用于取消和恢复。
type Job struct {
	Dedupe     string    `gorm:"column:dedupe;primaryKey;size:191" json:"dedupe"`
	TaskID     string    `gorm:"column:task_id;size:191;not null" json:"task_id"`
	UserID     uint64    `gorm:"column:user_id;not null;index:idx_jobs_relation" json:"user_id"`
	RelationID uint64    `gorm:"column:relation_id;not null;index:idx_jobs_relation" json:"relation_id"`
	EventID    uint64    `gorm:"column:event_id;not null;default:0" json:"event_id"`
	Type       string    `gorm:"column:type;size:20;not null" json:"type"`
	Payload    string    `gorm:"column:payload;type:text;not null" json:"-"`
	Version    int64     `gorm:"column:version;not null" json:"version"`
	NotifyAt   int64     `gorm:"column:notify_at;not null" json:"notify_at"`
	CreatedAt  time.Time `gorm:"column:created_at" json:"created_at"`
	UpdatedAt  time.Time `gorm:"column:updated_at" json:"updated_at"`
}

func (Job) TableName() string { return "reminder_jobs" }

// RelationState 记录一段关系最近一次排程/取消的版本，用于拒绝乱序的过期请求。
type RelationState struct {
	UserID     uint64    `gorm:"column:user_id;primaryKey" json:"user_id"`
	RelationID uint64    `gorm:"column:relation_id;primaryKey" json:"relation_id"`
	Version    int64     `gorm:"column:version;not null" json:"version"`
	Cancelled  bool      `gorm:"column:cancelled;not null;default:false" json:"cancelled"`
	UpdatedAt  time.Time `gorm:"column:updated_at" json:"updated_at"`
}

func (RelationState) TableName() string { return "reminder_relation_state" }

// DeliveryLog 记录每次发信结果，便于排查死信与跳过原因。
type DeliveryLog struct {
	ID         uint64    `gorm:"column:id;primaryKey" json:"id"`
	Dedupe     string    `gorm:"column:dedupe;size:191;not null;index" json:"dedupe"`
	TaskID     string    `gorm:"column:task_id;size:191;not null" json:"task_id"`
	UserID     uint64    `gorm:"column:user_id;not null" json:"user_id"`
	RelationID uint64    `gorm:"column:relation_id;not null" json:"relation_id"`
	EventID    uint64    `gorm:"column:event_id;not null;default:0" json:"event_id"`
	Status     string    `gorm:"column:status;size:20;not null" json:"status"`
	Error      string    `gorm:"column:error;size:500;not null;default:''" json:"error"`
	CreatedAt  time.Time `gorm:"column:created_at" json:"created_at"`
}

func (DeliveryLog) TableName() string { return "reminder_delivery_logs" }
