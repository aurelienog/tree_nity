package client

import "github.com/spf13/cobra"

// Command represents a parsed CLI command.
type Command struct {
	IPCIdentifier string
	Name          string
	Topic         string
	ClientID      string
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

	rootCmd.AddCommand(
		newCreateCommand(command),
		newListCommand(command),
		newInfoCommand(command),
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
			command.Name = "info"
			command.ClientID = args[0]
			return nil
		},
	}
}
