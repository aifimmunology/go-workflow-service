// Package log is a thin slog wrapper that keeps the engine's
// log.Main.Info("message", log.D{...}) call style.
package log

import (
	"context"
	"fmt"
	"log/slog"
)

// D is a set of structured log fields.
type D map[string]any

type Logger struct{ l func() *slog.Logger }

// Main is the engine's logger. It follows slog.Default(), so configure that.
var Main = &Logger{l: slog.Default}

func (lg *Logger) emit(level slog.Level, msg any, d []D) {
	var attrs []any
	for _, m := range d {
		for k, v := range m {
			attrs = append(attrs, k, v)
		}
	}
	lg.l().Log(context.Background(), level, fmt.Sprint(msg), attrs...)
}

func (lg *Logger) Debug(msg any, d ...D)   { lg.emit(slog.LevelDebug, msg, d) }
func (lg *Logger) Info(msg any, d ...D)    { lg.emit(slog.LevelInfo, msg, d) }
func (lg *Logger) Warning(msg any, d ...D) { lg.emit(slog.LevelWarn, msg, d) }
func (lg *Logger) Error(msg any, d ...D)   { lg.emit(slog.LevelError, msg, d) }
