package store

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"unlink_prekey/model"
)

type MongoStore struct {
	client *mongo.Client
	db     *mongo.Database
	tasks  *mongo.Collection
}

func NewMongoStore(ctx context.Context, uri, dbName string) (*MongoStore, error) {
	clientOpts := options.Client().ApplyURI(uri).
		SetConnectTimeout(10 * time.Second).
		SetServerSelectionTimeout(5 * time.Second)

	client, err := mongo.Connect(ctx, clientOpts)
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		return nil, err
	}

	db := client.Database(dbName)
	s := &MongoStore{
		client: client,
		db:     db,
		tasks:  db.Collection("tasks"),
	}

	s.ensureIndexes(ctx)
	return s, nil
}

func (s *MongoStore) ensureIndexes(ctx context.Context) {
	s.tasks.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "started_at", Value: -1}},
	})
}

// logCollection 按集群 ID 返回独立的日志集合，命名: logs_{cluster_id}
func (s *MongoStore) logCollection(clusterID string) *mongo.Collection {
	name := fmt.Sprintf("logs_%s", clusterID)
	return s.db.Collection(name)
}

func (s *MongoStore) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}

// -------- Task CRUD --------

func (s *MongoStore) InsertTask(ctx context.Context, task *model.TaskDoc) error {
	_, err := s.tasks.InsertOne(ctx, task)
	return err
}

func (s *MongoStore) GetTask(ctx context.Context, id string) (*model.TaskDoc, error) {
	var doc model.TaskDoc
	err := s.tasks.FindOne(ctx, bson.M{"_id": id}).Decode(&doc)
	if err != nil {
		return nil, err
	}
	return &doc, nil
}

func (s *MongoStore) ListTasks(ctx context.Context, page, pageSize int64) ([]model.TaskDoc, int64, error) {
	total, err := s.tasks.CountDocuments(ctx, bson.M{})
	if err != nil {
		return nil, 0, err
	}

	skip := (page - 1) * pageSize
	opts := options.Find().
		SetSort(bson.D{{Key: "started_at", Value: -1}}).
		SetSkip(skip).
		SetLimit(pageSize)

	cursor, err := s.tasks.Find(ctx, bson.M{}, opts)
	if err != nil {
		return nil, 0, err
	}
	defer cursor.Close(ctx)

	var docs []model.TaskDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, 0, err
	}
	return docs, total, nil
}

func (s *MongoStore) UpdateTaskProgress(ctx context.Context, id string, scanned, deleted int64, node string) error {
	_, err := s.tasks.UpdateByID(ctx, id, bson.M{
		"$set": bson.M{
			"progress.scanned_keys": scanned,
			"progress.deleted_keys": deleted,
			"progress.current_node": node,
		},
	})
	return err
}

func (s *MongoStore) UpdateTaskStatus(ctx context.Context, id string, status model.TaskStatus, errMsg string, finishedAt *time.Time) error {
	set := bson.M{
		"status": status,
		"error":  errMsg,
	}
	if finishedAt != nil {
		set["finished_at"] = *finishedAt
	}
	_, err := s.tasks.UpdateByID(ctx, id, bson.M{"$set": set})
	return err
}

// -------- Log CRUD（按集群 ID 分集合）--------

func (s *MongoStore) AppendLog(ctx context.Context, clusterID, taskID string, level model.LogLevel, message string) error {
	coll := s.logCollection(clusterID)
	doc := model.TaskLogDoc{
		TaskID:  taskID,
		Time:    time.Now(),
		Level:   level,
		Message: message,
	}
	_, err := coll.InsertOne(ctx, doc)
	return err
}

func (s *MongoStore) GetLogs(ctx context.Context, clusterID, taskID string) ([]model.TaskLogDoc, error) {
	coll := s.logCollection(clusterID)
	opts := options.Find().SetSort(bson.D{{Key: "time", Value: 1}})
	cursor, err := coll.Find(ctx, bson.M{"task_id": taskID}, opts)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var docs []model.TaskLogDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}
	return docs, nil
}
