package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/config"
	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/model"
	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/queue"
	reminderpb "github.com/bulinbulin-nnnnnan/stayclose-grpc/reminder"
	"github.com/bulinbulin-nnnnnan/stayclose-reminder/internal/schedule"
)

// Service 实现 reminder.v1.ReminderService，负责计算下一次触发时间并维护 Redis 延迟队列。
type Service struct {
	reminderpb.UnimplementedReminderServiceServer

	cfg   *config.Config
	db    *gorm.DB
	queue *queue.Queue
}

func New(cfg *config.Config, db *gorm.DB, q *queue.Queue) *Service {
	return &Service{cfg: cfg, db: db, queue: q}
}

// Schedule 以替换语义写入一段关系的全部下一期任务。
func (s *Service) Schedule(ctx context.Context, req *reminderpb.ScheduleRequest) (*reminderpb.ScheduleResponse, error) {
	relation := req.GetRelation()
	if relation == nil {
		return nil, status.Error(codes.InvalidArgument, "relation 不能为空")
	}
	if relation.GetUserId() == 0 || relation.GetRelationId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id / relation_id 不能为空")
	}
	if relation.GetVersion() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "version 必须为 relation.updated_at 的 UnixMilli")
	}

	spec, err := fromProto(relation, s.cfg.Timezone)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	var state model.RelationState
	stateErr := s.db.WithContext(ctx).
		Where("user_id = ? AND relation_id = ?", spec.UserID, spec.ID).
		First(&state).Error
	if stateErr != nil && !errors.Is(stateErr, gorm.ErrRecordNotFound) {
		return nil, status.Errorf(codes.Internal, "读取排程版本失败: %v", stateErr)
	}
	if stateErr == nil {
		if state.Version > spec.Version || (state.Cancelled && state.Version >= spec.Version) {
			return &reminderpb.ScheduleResponse{Skipped: true}, nil
		}
	}

	var oldJobs []model.Job
	if err := s.db.WithContext(ctx).
		Where("user_id = ? AND relation_id = ?", spec.UserID, spec.ID).
		Find(&oldJobs).Error; err != nil {
		return nil, status.Errorf(codes.Internal, "读取旧任务失败: %v", err)
	}

	tasks := schedule.BuildRelationTasks(spec, time.Now())
	jobs := make([]model.Job, 0, len(tasks))
	members := make([]string, 0, len(tasks))
	for _, task := range tasks {
		payload, err := queue.Encode(task)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "序列化任务失败: %v", err)
		}
		jobs = append(jobs, model.Job{
			Dedupe:     task.Dedupe,
			TaskID:     task.TaskID,
			UserID:     task.UserID,
			RelationID: task.RelationID,
			EventID:    task.EventID,
			Type:       task.Type,
			Payload:    payload,
			Version:    task.Version,
			NotifyAt:   task.NotifyAt,
		})
		members = append(members, payload)
	}

	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("user_id = ? AND relation_id = ?", spec.UserID, spec.ID).
			Delete(&model.Job{}).Error; err != nil {
			return err
		}
		if len(jobs) > 0 {
			if err := tx.Create(&jobs).Error; err != nil {
				return err
			}
		}
		next := model.RelationState{
			UserID:     spec.UserID,
			RelationID: spec.ID,
			Version:    spec.Version,
			Cancelled:  false,
		}
		return tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "user_id"}, {Name: "relation_id"}},
			DoUpdates: clause.AssignmentColumns([]string{"version", "cancelled", "updated_at"}),
		}).Create(&next).Error
	}); err != nil {
		return nil, status.Errorf(codes.Internal, "保存排程失败: %v", err)
	}

	oldMembers := make([]string, 0, len(oldJobs))
	for _, job := range oldJobs {
		oldMembers = append(oldMembers, job.Payload)
	}
	if err := s.queue.Remove(ctx, oldMembers); err != nil {
		return nil, status.Errorf(codes.Internal, "清理旧延迟任务失败: %v", err)
	}
	for _, task := range tasks {
		if err := s.queue.Enqueue(ctx, task); err != nil {
			// 数据库已保存新任务，worker 启动/周期恢复会补齐 Redis。
			return nil, status.Errorf(codes.Internal, "写入延迟队列失败: %v", err)
		}
	}

	log.Printf("[scheduler] 排程完成 user=%d relation=%d version=%d tasks=%d",
		spec.UserID, spec.ID, spec.Version, len(tasks))
	return &reminderpb.ScheduleResponse{Scheduled: int32(len(tasks))}, nil
}

// Cancel 取消一段关系或其中某个事项的全部待触发任务。
func (s *Service) Cancel(ctx context.Context, req *reminderpb.CancelRequest) (*reminderpb.CancelResponse, error) {
	userID := req.GetUserId()
	relationID := req.GetRelationId()
	if userID == 0 || relationID == 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id / relation_id 不能为空")
	}
	if req.GetVersion() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "version 不能为空")
	}

	var state model.RelationState
	stateErr := s.db.WithContext(ctx).
		Where("user_id = ? AND relation_id = ?", userID, relationID).
		First(&state).Error
	if stateErr != nil && !errors.Is(stateErr, gorm.ErrRecordNotFound) {
		return nil, status.Errorf(codes.Internal, "读取排程版本失败: %v", stateErr)
	}
	if stateErr == nil && state.Version > req.GetVersion() {
		return &reminderpb.CancelResponse{Skipped: true}, nil
	}

	query := s.db.WithContext(ctx).Where("user_id = ? AND relation_id = ?", userID, relationID)
	if req.GetEventId() > 0 {
		query = query.Where("event_id = ?", req.GetEventId())
	}
	var jobs []model.Job
	if err := query.Find(&jobs).Error; err != nil {
		return nil, status.Errorf(codes.Internal, "读取待取消任务失败: %v", err)
	}

	version := req.GetVersion()
	if stateErr == nil && state.Version > version {
		version = state.Version
	}

	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		deleteQuery := tx.Where("user_id = ? AND relation_id = ?", userID, relationID)
		if req.GetEventId() > 0 {
			deleteQuery = deleteQuery.Where("event_id = ?", req.GetEventId())
		}
		if err := deleteQuery.Delete(&model.Job{}).Error; err != nil {
			return err
		}
		if req.GetEventId() > 0 {
			// 单个事项取消不影响整段关系的版本与取消状态。
			return nil
		}
		next := model.RelationState{
			UserID:     userID,
			RelationID: relationID,
			Version:    version,
			Cancelled:  true,
		}
		return tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "user_id"}, {Name: "relation_id"}},
			DoUpdates: clause.AssignmentColumns([]string{"version", "cancelled", "updated_at"}),
		}).Create(&next).Error
	}); err != nil {
		return nil, status.Errorf(codes.Internal, "取消排程失败: %v", err)
	}

	members := make([]string, 0, len(jobs))
	for _, job := range jobs {
		members = append(members, job.Payload)
	}
	if err := s.queue.Remove(ctx, members); err != nil {
		return nil, status.Errorf(codes.Internal, "清理延迟任务失败: %v", err)
	}

	log.Printf("[scheduler] 取消完成 user=%d relation=%d event=%d cancelled=%d",
		userID, relationID, req.GetEventId(), len(jobs))
	return &reminderpb.CancelResponse{Cancelled: int32(len(jobs))}, nil
}

func fromProto(relation *reminderpb.Relation, defaultTimezone string) (schedule.Relation, error) {
	timezone := relation.GetTimezone()
	if timezone == "" {
		timezone = defaultTimezone
	}

	birthday, birthdayOK, err := parseDate(relation.GetBirthday())
	if err != nil {
		return schedule.Relation{}, fmt.Errorf("birthday 格式错误: %w", err)
	}

	spec := schedule.Relation{
		UserID:              relation.GetUserId(),
		ID:                  relation.GetRelationId(),
		Name:                relation.GetName(),
		Email:               relation.GetEmail(),
		Likes:               relation.GetLikes(),
		Birthday:            birthday,
		BirthdayOK:          birthdayOK,
		BirthdayRemind:      relation.GetBirthdayRemind(),
		BirthdayAdvanceDays: int(relation.GetBirthdayAdvanceDays()),
		BirthdayRemindTime:  relation.GetBirthdayRemindTime(),
		Version:             relation.GetVersion(),
		Timezone:            timezone,
		Events:              make([]schedule.Event, 0, len(relation.GetEvents())),
	}
	if spec.BirthdayRemindTime == "" {
		spec.BirthdayRemindTime = "09:00"
	}

	for _, item := range relation.GetEvents() {
		eventDate, eventDateOK, err := parseDate(item.GetEventDate())
		if err != nil {
			return schedule.Relation{}, fmt.Errorf("event %d event_date 格式错误: %w", item.GetEventId(), err)
		}

		var weekday *int
		if item.GetWeekday() != 0 || item.GetRecurrence() == "weekly" {
			value := int(item.GetWeekday())
			weekday = &value
		}
		var dayOfMonth *int
		if item.GetDayOfMonth() > 0 {
			value := int(item.GetDayOfMonth())
			dayOfMonth = &value
		}
		remindTime := item.GetRemindTime()
		if remindTime == "" {
			remindTime = "09:00"
		}

		spec.Events = append(spec.Events, schedule.Event{
			ID:          item.GetEventId(),
			Title:       item.GetTitle(),
			Recurrence:  item.GetRecurrence(),
			EventDate:   eventDate,
			EventDateOK: eventDateOK,
			Weekday:     weekday,
			DayOfMonth:  dayOfMonth,
			Remind:      item.GetRemind(),
			Enabled:     item.GetEnabled(),
			RemindTime:  remindTime,
			AdvanceDays: int(item.GetAdvanceDays()),
		})
	}

	return spec, nil
}

func parseDate(value string) (time.Time, bool, error) {
	if value == "" {
		return time.Time{}, false, nil
	}
	parsed, err := time.ParseInLocation("2006-01-02", value, time.Local)
	if err != nil {
		return time.Time{}, false, err
	}
	return parsed, true, nil
}
