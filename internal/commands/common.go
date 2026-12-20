package commands

import (
	"apercu-cli/internal/metrics"
	"apercu-cli/internal/migration"
	"apercu-cli/internal/seeding"
	"apercu-cli/output"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"

	_ "github.com/lib/pq"
)

func ApplySeeding(seedHandler seeding.HandlerInterface) string {
	if seedHandler == nil {
		return ""
	}

	seedHandler.Apply()

	if runnerOutput || seedHandler.GetOutput().FailedCount > 0 {
		_, _ = fmt.Fprintln(log.Writer(), "\n-----Seeding output-----")
		if seedHandler.GetOutput().Logs != nil {
			_, _ = fmt.Fprintln(log.Writer(), *seedHandler.GetOutput().Logs)
		}
		_, _ = fmt.Fprintln(log.Writer(), "---------------------")
	}

	var seedingMessage string
	if errCount := seedHandler.GetOutput().FailedCount; errCount > 0 {
		seedingMessage = fmt.Sprintf("Seeding completed with %d errors", errCount)
	} else {
		seedingMessage = "Seeding completed successfully"
	}

	if duration := seedHandler.GetOutput().Duration; duration != "" {
		seedingMessage += fmt.Sprintf(", completed in %s", duration)
	}
	seedingMessage += fmt.Sprintf(", %d files applied successfully", seedHandler.GetOutput().SuccessCount)

	return seedingMessage
}

// ApplyMigration runs the migration between the metrics captures; on error it also returns the step that failed.
func ApplyMigration(ctx context.Context, migrationHandler migration.HandlerInterface, metricHandler *metrics.MetricsHandler) (string, output.FailedStep, error) {
	if migrationHandler == nil {
		return "", "", nil
	}

	// Get pre migration metrics
	if err := metricHandler.CollectPreMigrationMetrics(); err != nil {
		return "", output.StepMetricsCapture, err
	}

	// Get the migration output pointer
	migrationOutput := migrationHandler.GetOutput()

	// Apply the migrations
	if err := migrationHandler.Apply(ctx); err != nil {
		if migrationOutput.Logs != nil {
			_, _ = fmt.Fprintln(log.Writer(), "\n-----Migration runner output-----")
			_, _ = fmt.Fprintln(log.Writer(), *migrationOutput.Logs)
			_, _ = fmt.Fprintln(log.Writer(), "---------------------------------")
		}
		return "", output.StepMigration, fmt.Errorf("migration failed: %w", err)
	}

	if runnerOutput {
		if migrationOutput.Logs != nil {
			_, _ = fmt.Fprintln(log.Writer(), "\n-----Migration runner output-----")
			_, _ = fmt.Fprintln(log.Writer(), *migrationOutput.Logs)
			_, _ = fmt.Fprintln(log.Writer(), "---------------------------------")
		}
	}

	// Collect post migration metrics and output
	if err := metricHandler.CollectPostMigrationMetrics(migrationOutput.PgProxyLogs); err != nil {
		return "", output.StepMetricsCapture, err
	}
	metricsOutput, err := metricHandler.GetOutput()
	if err != nil {
		slog.Error("Error collecting post migration metrics", "err", err)
	} else {
		migrationOutput.Metrics = metricsOutput
	}
	metricHandler.Close()

	// Generate the migration message
	migrationMessage := "Migration completed successfully"
	if migrationOutput.Duration != "" {
		migrationMessage += fmt.Sprintf(", completed in %s", migrationOutput.Duration)
	}
	migrationMessage += fmt.Sprintf(", %d migrations applied", migrationOutput.Count)

	return migrationMessage, "", nil
}

func SaveOutputInFile(path string, output *output.PreviewOutput) error {
	content, err := json.Marshal(output)
	if err != nil {
		return errors.New(fmt.Sprintf("Failed to save output file: %v", err))
	}

	if err := os.WriteFile(path, content, 0644); err != nil {
		return errors.New(fmt.Sprintf("Failed to save output file: %v", err))
	}

	slog.Debug("Output file saved", "path", path)
	return nil
}

func SaveMarkdownFile(path string, output *output.PreviewOutput) error {
	content, err := output.RenderMarkdown()
	if err != nil {
		return errors.New(fmt.Sprintf("Failed to render markdown output: %v", err))
	}

	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		return errors.New(fmt.Sprintf("Failed to save markdown file: %v", err))
	}

	slog.Debug("Markdown file saved", "path", path)
	return nil
}

// ErrorAndExit records the step that stopped the run, decides, and still writes the reports. The caller reconciles the
// warnings first.
func ErrorAndExit(step output.FailedStep, err error, outputData *output.PreviewOutput) error {
	outputData.SetFailure(step, err)
	outputData.Decide()

	if markdownOutput != "" {
		if err := SaveMarkdownFile(markdownOutput, outputData); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
		}
	}

	if outputFile != "" {
		if err := SaveOutputInFile(outputFile, outputData); err != nil {
			return err
		}
	}
	return err
}
