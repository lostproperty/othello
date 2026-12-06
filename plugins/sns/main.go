// Command othello-sink-sns is the official Othello external sink plugin for AWS SNS.
//
// It publishes normalized AIEvent payloads to an SNS topic and automatically attaches
// SNS MessageAttributes (`ai.source`, `ai.event_type`, `ai.tool.name`, `ai.skill.name`,
// `ai.mcp.server`) so downstream SQS queues, Lambdas, and microservices can attach
// native AWS SNS filter policies without reading every message body.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
)

type pluginRequest struct {
	Op         string            `json:"op"`
	Subscriber string            `json:"subscriber,omitempty"`
	Type       string            `json:"type,omitempty"`
	Options    map[string]any    `json:"options,omitempty"`
	Signal     string            `json:"signal,omitempty"`
	Events     []json.RawMessage `json:"events,omitempty"`
}

type pluginResponse struct {
	OK       bool   `json:"ok"`
	BytesOut int    `json:"bytes_out,omitempty"`
	Error    string `json:"error,omitempty"`
}

type eventAttrs struct {
	Source    string `json:"source"`
	EventType string `json:"event_type"`
	ToolName  string `json:"tool_name"`
	SkillName string `json:"skill_name"`
	MCPServer string `json:"mcp_server"`
	SessionID string `json:"session_id"`
}

type snsPublisher interface {
	Publish(ctx context.Context, in *sns.PublishInput) error
}

type awsSNSPublisher struct{ client *sns.Client }

func (p *awsSNSPublisher) Publish(ctx context.Context, in *sns.PublishInput) error {
	_, err := p.client.Publish(ctx, in)
	return err
}

type snsSink struct {
	pub            snsPublisher
	topicARN       string
	mode           string // "per_event" (default) | "batch"
	messageGroupID string
	isFIFO         bool
}

func newSNSSink(ctx context.Context, opts map[string]any, pub snsPublisher) (*snsSink, error) {
	topicARN := optString(opts, "topic_arn", "")
	if topicARN == "" {
		return nil, fmt.Errorf("options.topic_arn is required")
	}
	region := optString(opts, "region", inferRegionFromARN(topicARN))
	endpoint := optString(opts, "endpoint", "")
	mode := optString(opts, "mode", "per_event")
	if mode != "per_event" && mode != "batch" {
		return nil, fmt.Errorf("options.mode must be 'per_event' or 'batch'")
	}

	if pub == nil {
		var loadOpts []func(*awsconfig.LoadOptions) error
		if region != "" {
			loadOpts = append(loadOpts, awsconfig.WithRegion(region))
		}
		accessKey := optString(opts, "access_key_id", "")
		secretKey := optString(opts, "secret_access_key", "")
		sessionTok := optString(opts, "session_token", "")
		if accessKey != "" && secretKey != "" {
			loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(accessKey, secretKey, sessionTok),
			))
		}
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
		if err != nil {
			return nil, fmt.Errorf("load AWS config: %w", err)
		}
		client := sns.NewFromConfig(awsCfg, func(o *sns.Options) {
			if endpoint != "" {
				o.BaseEndpoint = aws.String(endpoint)
			}
		})
		pub = &awsSNSPublisher{client: client}
	}

	return &snsSink{
		pub:            pub,
		topicARN:       topicARN,
		mode:           mode,
		messageGroupID: optString(opts, "message_group_id", "othello"),
		isFIFO:         strings.HasSuffix(topicARN, ".fifo"),
	}, nil
}

func (s *snsSink) export(ctx context.Context, signal string, events []json.RawMessage) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}

	if s.mode == "batch" {
		body, err := json.Marshal(map[string]any{
			"signal": signal,
			"count":  len(events),
			"events": events,
		})
		if err != nil {
			return 0, err
		}
		in := &sns.PublishInput{
			TopicArn: aws.String(s.topicARN),
			Message:  aws.String(string(body)),
			MessageAttributes: map[string]types.MessageAttributeValue{
				"ai.signal": strAttr(signal),
			},
		}
		if s.isFIFO {
			in.MessageGroupId = aws.String(s.messageGroupID)
		}
		if err := s.pub.Publish(ctx, in); err != nil {
			return 0, err
		}
		return len(body), nil
	}

	totalBytes := 0
	for _, raw := range events {
		var ea eventAttrs
		_ = json.Unmarshal(raw, &ea)

		attrs := map[string]types.MessageAttributeValue{}
		if signal != "" {
			attrs["ai.signal"] = strAttr(signal)
		}
		if ea.Source != "" {
			attrs["ai.source"] = strAttr(ea.Source)
		}
		if ea.EventType != "" {
			attrs["ai.event_type"] = strAttr(ea.EventType)
		}
		if ea.ToolName != "" {
			attrs["ai.tool.name"] = strAttr(ea.ToolName)
		}
		if ea.SkillName != "" {
			attrs["ai.skill.name"] = strAttr(ea.SkillName)
		}
		if ea.MCPServer != "" {
			attrs["ai.mcp.server"] = strAttr(ea.MCPServer)
		}

		msg := string(raw)
		in := &sns.PublishInput{
			TopicArn:          aws.String(s.topicARN),
			Message:           aws.String(msg),
			MessageAttributes: attrs,
		}
		if s.isFIFO {
			grp := s.messageGroupID
			if ea.SessionID != "" {
				grp = ea.SessionID
			}
			in.MessageGroupId = aws.String(grp)
		}
		if err := s.pub.Publish(ctx, in); err != nil {
			return totalBytes, err
		}
		totalBytes += len(msg)
	}
	return totalBytes, nil
}

func strAttr(v string) types.MessageAttributeValue {
	return types.MessageAttributeValue{
		DataType:    aws.String("String"),
		StringValue: aws.String(v),
	}
}

func inferRegionFromARN(arn string) string {
	// arn:aws:sns:<region>:<account>:<topic>
	parts := strings.Split(arn, ":")
	if len(parts) >= 4 && parts[3] != "" {
		return parts[3]
	}
	return "us-east-1"
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key].(string); ok && v != "" {
		return v
	}
	return def
}

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 32*1024*1024)
	enc := json.NewEncoder(os.Stdout)

	var sink *snsSink

	for sc.Scan() {
		var req pluginRequest
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
			continue
		}
		switch req.Op {
		case "init":
			var err error
			sink, err = newSNSSink(context.Background(), req.Options, nil)
			if err != nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
				continue
			}
			_ = enc.Encode(pluginResponse{OK: true})
		case "export":
			if sink == nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: "plugin not initialized"})
				continue
			}
			n, err := sink.export(context.Background(), req.Signal, req.Events)
			if err != nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
				continue
			}
			_ = enc.Encode(pluginResponse{OK: true, BytesOut: n})
		case "close":
			_ = enc.Encode(pluginResponse{OK: true})
			return
		default:
			_ = enc.Encode(pluginResponse{OK: false, Error: "unknown op: " + req.Op})
		}
	}
}
