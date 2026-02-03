-- PostgreSQL Messaging Library Schema
-- Supports message persistence, LISTEN/NOTIFY, and concurrent consumers

-- Enable UUID generation
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- Message status enum type
DO $$ BEGIN
    CREATE TYPE message_status AS ENUM (
        'pending',
        'processing',
        'completed',
        'failed',
        'dead_letter'
    );
EXCEPTION
    WHEN duplicate_object THEN null;
END $$;

-- Queues metadata table
CREATE TABLE IF NOT EXISTS queues (
    name VARCHAR(255) PRIMARY KEY,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    max_retries INTEGER NOT NULL DEFAULT 3,
    visibility_timeout INTEGER NOT NULL DEFAULT 30,
    dead_letter_queue VARCHAR(255),

    CONSTRAINT visibility_timeout_positive CHECK (visibility_timeout > 0),
    CONSTRAINT max_retries_non_negative CHECK (max_retries >= 0),
    CONSTRAINT no_self_dlq CHECK (dead_letter_queue != name)
);

-- Main messages table
CREATE TABLE IF NOT EXISTS messages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    queue VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    status message_status NOT NULL DEFAULT 'pending',
    attempt INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    available_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMP WITH TIME ZONE,
    error TEXT,

    -- Constraints
    CONSTRAINT attempt_non_negative CHECK (attempt >= 0),
    CONSTRAINT fk_queue FOREIGN KEY (queue) REFERENCES queues(name) ON DELETE CASCADE
);

-- Indexes for efficient queries
CREATE INDEX IF NOT EXISTS idx_messages_queue_status_available
    ON messages (queue, status, available_at)
    WHERE status IN ('pending', 'failed');

CREATE INDEX IF NOT EXISTS idx_messages_created_at
    ON messages (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_messages_queue_created
    ON messages (queue, created_at DESC);

-- Trigger function to notify consumers on new messages
CREATE OR REPLACE FUNCTION notify_message_inserted()
RETURNS TRIGGER AS $$
BEGIN
    -- Send notification with message ID
    PERFORM pg_notify(
        'queue:' || NEW.queue,
        json_build_object(
            'id', NEW.id,
            'queue', NEW.queue,
            'created_at', NEW.created_at
        )::text
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger on INSERT to notify waiting consumers
DROP TRIGGER IF EXISTS trigger_notify_message ON messages;
CREATE TRIGGER trigger_notify_message
    AFTER INSERT ON messages
    FOR EACH ROW
    WHEN (NEW.status = 'pending')
    EXECUTE FUNCTION notify_message_inserted();

-- Function to fetch and lock next available message
CREATE OR REPLACE FUNCTION fetch_next_message(
    p_queue VARCHAR(255),
    p_visibility_timeout INTEGER DEFAULT 30
)
RETURNS TABLE (
    id UUID,
    queue VARCHAR(255),
    payload JSONB,
    status message_status,
    attempt INTEGER,
    created_at TIMESTAMP WITH TIME ZONE,
    available_at TIMESTAMP WITH TIME ZONE,
    error TEXT
) AS $$
BEGIN
    RETURN QUERY
    UPDATE messages
    SET
        status = 'processing',
        attempt = messages.attempt + 1,
        available_at = NOW() + (p_visibility_timeout || ' seconds')::INTERVAL,
        processed_at = NOW()
    WHERE messages.id = (
        SELECT messages.id
        FROM messages
        WHERE messages.queue = p_queue
          AND messages.status IN ('pending', 'failed')
          AND messages.available_at <= NOW()
        ORDER BY messages.created_at ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1
    )
    RETURNING
        messages.id,
        messages.queue,
        messages.payload,
        messages.status,
        messages.attempt,
        messages.created_at,
        messages.available_at,
        messages.error;
END;
$$ LANGUAGE plpgsql;

-- Function to mark message as completed
CREATE OR REPLACE FUNCTION complete_message(p_message_id UUID)
RETURNS BOOLEAN AS $$
DECLARE
    updated_rows INTEGER;
BEGIN
    UPDATE messages
    SET
        status = 'completed',
        processed_at = NOW(),
        error = NULL
    WHERE id = p_message_id
      AND status = 'processing';

    GET DIAGNOSTICS updated_rows = ROW_COUNT;
    RETURN updated_rows > 0;
END;
$$ LANGUAGE plpgsql;

-- Function to mark message as failed with retry logic
CREATE OR REPLACE FUNCTION fail_message(
    p_message_id UUID,
    p_error TEXT,
    p_max_retries INTEGER DEFAULT 3,
    p_backoff_seconds INTEGER DEFAULT 60
)
RETURNS BOOLEAN AS $$
DECLARE
    current_attempt INTEGER;
    updated_rows INTEGER;
BEGIN
    -- Get current attempt
    SELECT attempt INTO current_attempt
    FROM messages
    WHERE id = p_message_id;

    -- Determine if should move to dead letter or retry
    IF current_attempt >= p_max_retries THEN
        -- Move to dead letter
        UPDATE messages
        SET
            status = 'dead_letter',
            error = p_error,
            processed_at = NOW()
        WHERE id = p_message_id
          AND status = 'processing';
    ELSE
        -- Schedule for retry with exponential backoff
        UPDATE messages
        SET
            status = 'failed',
            error = p_error,
            available_at = NOW() + (p_backoff_seconds * POWER(2, attempt - 1) || ' seconds')::INTERVAL,
            processed_at = NOW()
        WHERE id = p_message_id
          AND status = 'processing';
    END IF;

    GET DIAGNOSTICS updated_rows = ROW_COUNT;
    RETURN updated_rows > 0;
END;
$$ LANGUAGE plpgsql;

-- Function to get queue statistics
CREATE OR REPLACE FUNCTION get_queue_stats(p_queue VARCHAR(255))
RETURNS TABLE (
    queue_name VARCHAR(255),
    pending_count BIGINT,
    processing_count BIGINT,
    failed_count BIGINT,
    completed_count BIGINT,
    dead_letter_count BIGINT,
    oldest_pending TIMESTAMP WITH TIME ZONE
) AS $$
BEGIN
    RETURN QUERY
    SELECT
        p_queue,
        COUNT(*) FILTER (WHERE status = 'pending'),
        COUNT(*) FILTER (WHERE status = 'processing'),
        COUNT(*) FILTER (WHERE status = 'failed'),
        COUNT(*) FILTER (WHERE status = 'completed'),
        COUNT(*) FILTER (WHERE status = 'dead_letter'),
        MIN(created_at) FILTER (WHERE status = 'pending')
    FROM messages
    WHERE queue = p_queue;
END;
$$ LANGUAGE plpgsql;

-- Function to purge queue (remove all messages)
CREATE OR REPLACE FUNCTION purge_queue(p_queue VARCHAR(255))
RETURNS INTEGER AS $$
DECLARE
    deleted_count INTEGER;
BEGIN
    DELETE FROM messages
    WHERE queue = p_queue;

    GET DIAGNOSTICS deleted_count = ROW_COUNT;
    RETURN deleted_count;
END;
$$ LANGUAGE plpgsql;

-- Comments for documentation
COMMENT ON TABLE messages IS 'Stores all messages for all queues';
COMMENT ON TABLE queues IS 'Queue metadata and configuration';
COMMENT ON FUNCTION fetch_next_message IS 'Atomically fetch and lock next available message';
COMMENT ON FUNCTION complete_message IS 'Mark message as successfully processed';
COMMENT ON FUNCTION fail_message IS 'Mark message as failed with retry logic';
COMMENT ON FUNCTION get_queue_stats IS 'Get statistics for a queue';
COMMENT ON FUNCTION purge_queue IS 'Remove all messages from a queue';
