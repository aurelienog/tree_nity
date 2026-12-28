package client

import (
	"errors"
	"os"
	"regexp"

	"github.com/spf13/cobra"
)

var nameRegex = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,32}$`)

// Command represents a parsed CLI command.
type Command struct {
	IPCIdentifier string
	Name          string
	Topic         string
	ClientID      string
	Raw           bool
	Prefix        string
	Offset        *uint32
}

// ParseArgs parses CLI arguments and returns a Command.
func ParseArgs(args []string) (*Command, error) {
	if len(args) == 0 {
		return nil, ErrMissingIPCIdentifier
	}

	command := &Command{
		IPCIdentifier: args[0],
	}

	rootCmd := &cobra.Command{
		Use:           "client",
		Short:         "Treenity message queue client",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return ErrInvalidCommand
		},
	}

	rootCmd.SetOut(os.Stderr)
	rootCmd.SetErr(os.Stderr)

	rootCmd.AddCommand(
		newCreateCommand(command),
		newListCommand(command),
		newInfoCommand(command),
		newProduceCommand(command),
		newSubscribeCommand(command),
	)

	// The first argument is the IPC identifier.
	// Cobra receives the remaining arguments.
	rootCmd.SetArgs(args[1:])

	if err := rootCmd.Execute(); err != nil {
		return nil, err
	}

	return command, nil
}

func newCreateCommand(command *Command) *cobra.Command {
	return &cobra.Command{
		Use:   "create <topic_name>",
		Short: "Create a topic",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !validateName(args[0]) {
				return errors.New("invalid topic name")
			}

			command.Name = "create"
			command.Topic = args[0]
			return nil
		},
	}
}

func newListCommand(command *Command) *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List available topics",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			command.Name = "list"
			return nil
		},
	}
}

func newInfoCommand(command *Command) *cobra.Command {
	return &cobra.Command{
		Use:   "info <subscriber_name>",
		Short: "Get subscriber information",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !validateName(args[0]) {
				return errors.New("invalid client ID")
			}

			command.Name = "info"
			command.ClientID = args[0]
			return nil
		},
	}
}

func newProduceCommand(command *Command) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "produce <topic_name>",
		Short: "Produce messages to a topic",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !validateName(args[0]) {
				return errors.New("invalid topic name")
			}

			command.Name = "produce"
			command.Topic = args[0]
			return nil
		},
	}

	cmd.Flags().BoolVar(&command.Raw, "raw", false, "Read messages in raw binary format")

	return cmd
}

func newSubscribeCommand(command *Command) *cobra.Command {
	var offset uint32

	cmd := &cobra.Command{
		Use:   "subscribe <topic_name> <subscriber_name>",
		Short: "Subscribe to a topic",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !validateName(args[0]) {
				return errors.New("invalid topic name")
			}

			if !validateName(args[1]) {
				return errors.New("invalid client ID")
			}

			command.Name = "subscribe"
			command.Topic = args[0]
			command.ClientID = args[1]

			if cmd.Flags().Changed("offset") {
				command.Offset = &offset
			}

			return nil
		},
	}

	cmd.Flags().StringVar(
		&command.Prefix,
		"prefix",
		"",
		"Filter messages by key prefix",
	)

	cmd.Flags().Uint32Var(
		&offset,
		"offset",
		0,
		"Starting offset",
	)

	cmd.Flags().BoolVar(
		&command.Raw,
		"raw",
		false,
		"Read messages in raw binary format",
	)

	return cmd
}

func validateName(name string) bool {
	return nameRegex.MatchString(name)
}
