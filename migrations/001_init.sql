-- StayClose reminder 数据库初始化脚本
-- 独立库：stayclose_reminder
-- MySQL 8.0+ / utf8mb4

CREATE DATABASE IF NOT EXISTS `stayclose_reminder`
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE `stayclose_reminder`;

-- 排程索引：保存 Redis ZSet member 原文，用于取消、替换和 Redis 丢失后的恢复
CREATE TABLE IF NOT EXISTS `reminder_jobs` (
  `dedupe` VARCHAR(191) NOT NULL,
  `task_id` VARCHAR(191) NOT NULL,
  `user_id` BIGINT UNSIGNED NOT NULL,
  `relation_id` BIGINT UNSIGNED NOT NULL,
  `event_id` BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `type` VARCHAR(20) NOT NULL COMMENT 'birthday / event',
  `payload` TEXT NOT NULL COMMENT 'Redis ZSet member JSON 原文',
  `version` BIGINT NOT NULL COMMENT 'relation.updated_at UnixMilli',
  `notify_at` BIGINT NOT NULL COMMENT '触发时间 Unix 秒',
  `created_at` DATETIME(3) NULL,
  `updated_at` DATETIME(3) NULL,
  PRIMARY KEY (`dedupe`),
  KEY `idx_jobs_relation` (`user_id`, `relation_id`),
  KEY `idx_jobs_notify_at` (`notify_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='提醒排程索引';

-- 关系维度的版本与取消状态，拒绝乱序的过期 Schedule 请求
CREATE TABLE IF NOT EXISTS `reminder_relation_state` (
  `user_id` BIGINT UNSIGNED NOT NULL,
  `relation_id` BIGINT UNSIGNED NOT NULL,
  `version` BIGINT NOT NULL,
  `cancelled` TINYINT(1) NOT NULL DEFAULT 0,
  `updated_at` DATETIME(3) NULL,
  PRIMARY KEY (`user_id`, `relation_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='关系排程版本';

-- 发信与跳过记录，便于排查投递结果
CREATE TABLE IF NOT EXISTS `reminder_delivery_logs` (
  `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `dedupe` VARCHAR(191) NOT NULL,
  `task_id` VARCHAR(191) NOT NULL,
  `user_id` BIGINT UNSIGNED NOT NULL,
  `relation_id` BIGINT UNSIGNED NOT NULL,
  `event_id` BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `status` VARCHAR(20) NOT NULL COMMENT 'sent / skipped / dead',
  `error` VARCHAR(500) NOT NULL DEFAULT '',
  `created_at` DATETIME(3) NULL,
  PRIMARY KEY (`id`),
  KEY `idx_delivery_logs_dedupe` (`dedupe`),
  KEY `idx_delivery_logs_user` (`user_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='提醒投递日志';
