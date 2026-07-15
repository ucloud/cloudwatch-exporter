package log

import (
	"context"
	"sync"

	"github.com/natefinch/lumberjack"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"cloudwatch-exporter/config"
	"cloudwatch-exporter/pkg/uuid"
)

var (
	l          *Logger
	once       sync.Once
	fallbackOnce sync.Once
	fallbackLog *zap.SugaredLogger
)

func getFallback() *zap.SugaredLogger {
	fallbackOnce.Do(func() {
		cfg := zap.NewDevelopmentConfig()
		cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
		cfg.EncoderConfig.EncodeLevel = zapcore.CapitalLevelEncoder
		logger, _ := cfg.Build()
		fallbackLog = logger.Sugar()
	})
	return fallbackLog
}

var levels = map[string]zapcore.Level{
	"debug":  zap.DebugLevel,
	"info":   zap.InfoLevel,
	"warn":   zap.WarnLevel,
	"error":  zap.ErrorLevel,
	"dpanic": zap.DPanicLevel,
	"panic":  zap.PanicLevel,
	"fatal":  zap.FatalLevel,
}

const defaultLevel = "info"
const DefaultTrace string = "trace-id"

type Logger struct {
	zapLog *zap.SugaredLogger
}

func New(cfg *config.LogOptions) *Logger {
	once.Do(func() {
		if cfg.File == "" || cfg.File == "stdout" {
			l = newStdoutLog(cfg)
		} else {
			l = newFileLog(cfg)
		}
	})
	return l
}

func (l *Logger) LogWithCtx(ctx ...context.Context) *zap.SugaredLogger {
	if len(ctx) == 0 {
		return l.zapLog
	}
	return l.zapLog.Named(GetTraceID(ctx[0]))
}
func (l *Logger) Log(ctx ...context.Context) *zap.SugaredLogger {
	if len(ctx) == 0 {
		return l.zapLog
	}
	return l.zapLog.Named(GetTraceID(ctx[0]))
}

func Log() *zap.SugaredLogger {
	if l == nil {
		return getFallback()
	}
	return l.zapLog
}

func LogWithCtx(ctx ...context.Context) *zap.SugaredLogger {
	zapLog := Log()
	if len(ctx) == 0 {
		return zapLog
	}
	return zapLog.Named(GetTraceID(ctx[0]))
}

func getEncoder() zapcore.Encoder {
	encoderConfig := zap.NewProductionEncoderConfig()
	encoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	encoderConfig.EncodeLevel = zapcore.CapitalLevelEncoder
	return zapcore.NewConsoleEncoder(encoderConfig)
}

func newFileLog(cfg *config.LogOptions) *Logger {
	// 创建encoder
	encoder := getEncoder()

	// 创建writeSyncer
	lumberJackLogger := &lumberjack.Logger{
		Filename:   cfg.File,
		MaxSize:    cfg.MaxSize,
		MaxBackups: cfg.MaxBackups,
		MaxAge:     cfg.MaxAge,
		Compress:   cfg.Compress,
	}
	writeSyncer := zapcore.AddSync(lumberJackLogger)

	core := zapcore.NewCore(encoder, writeSyncer, getLevel(cfg.Level))
	logger := zap.New(core, zap.AddCaller())

	return &Logger{zapLog: logger.Sugar()}
}

func newStdoutLog(cfg *config.LogOptions) *Logger {
	atomicLevel := zap.NewAtomicLevel()
	atomicLevel.SetLevel(getLevel(cfg.Level))

	productionConfig := zap.NewDevelopmentConfig()
	productionConfig.OutputPaths = []string{"stdout"}
	productionConfig.Level = atomicLevel
	productionConfig.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	productionConfig.EncoderConfig.EncodeLevel = zapcore.CapitalLevelEncoder

	logger, _ := productionConfig.Build()

	return &Logger{zapLog: logger.Sugar()}
}

func getLevel(level string) zapcore.Level {
	l, ok := levels[level]
	if !ok {
		return levels[defaultLevel]
	}
	return l
}

func GetTraceID(ctx context.Context) string {
	if v, ok := ctx.Value(DefaultTrace).(string); ok {
		return v
	}

	return uuid.UUID()
}
func SetTraceID(ctx context.Context, requestID string) context.Context {
	return context.WithValue(ctx, DefaultTrace, requestID)
}
