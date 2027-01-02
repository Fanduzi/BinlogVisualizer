package binlogviz

import (
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/spf13/cobra"

	"binlogviz/internal/clierr"
	"binlogviz/internal/i18n"
	"binlogviz/internal/mcpserver"
)

type mcpOptions struct {
	allowDirs      []string
	allowAnyPath   bool
	snapshotDir    string
	allowRemote    bool
	maxOutputBytes int
	maxConcurrent  int
	listTools      bool
}

func newMCPCommand() *cobra.Command {
	opts := &mcpOptions{}

	cmd := &cobra.Command{
		Use:           "mcp",
		Short:         i18n.T("cmd.mcp.short"),
		Long:          i18n.T("cmd.mcp.long"),
		Example:       `  binlogviz mcp --allow-dir . --list-tools`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runMCPCommand(cmd, opts)
		},
	}

	cmd.Flags().StringSliceVar(&opts.allowDirs, "allow-dir", nil, i18n.T("cmd.mcp.flag.allowDir"))
	cmd.Flags().BoolVar(&opts.allowAnyPath, "allow-any-path", false, i18n.T("cmd.mcp.flag.allowAnyPath"))
	cmd.Flags().StringVar(&opts.snapshotDir, "snapshot-dir", "", i18n.T("cmd.mcp.flag.snapshotDir"))
	cmd.Flags().BoolVar(&opts.allowRemote, "allow-remote", false, i18n.T("cmd.mcp.flag.allowRemote"))
	cmd.Flags().IntVar(&opts.maxOutputBytes, "max-output-bytes", mcpserver.DefaultMaxOutputBytes, i18n.T("cmd.mcp.flag.maxOutputBytes"))
	cmd.Flags().IntVar(&opts.maxConcurrent, "max-concurrent", mcpserver.DefaultMaxConcurrent, i18n.T("cmd.mcp.flag.maxConcurrent"))
	cmd.Flags().BoolVar(&opts.listTools, "list-tools", false, i18n.T("cmd.mcp.flag.listTools"))

	return cmd
}

func runMCPCommand(cmd *cobra.Command, opts *mcpOptions) error {
	if opts.maxOutputBytes <= 0 {
		return clierr.Errorf(clierr.KindUsage, "invalid --max-output-bytes %d: must be positive", opts.maxOutputBytes)
	}
	if opts.maxConcurrent <= 0 {
		return clierr.Errorf(clierr.KindUsage, "invalid --max-concurrent %d: must be positive", opts.maxConcurrent)
	}
	srv, err := newMCPServer(opts)
	if err != nil {
		return err
	}
	if opts.listTools {
		body, err := srv.CatalogJSON()
		if err != nil {
			return clierr.Wrap(clierr.KindOutput, err)
		}
		_, err = fmt.Fprint(cmd.OutOrStdout(), string(body))
		return clierr.Wrap(clierr.KindOutput, err)
	}
	if err := srv.Run(cmd.Context(), &mcp.StdioTransport{}); err != nil {
		return clierr.Wrap(clierr.KindError, err)
	}
	return nil
}

func newMCPServer(opts *mcpOptions) (*mcpserver.Server, error) {
	return mcpserver.NewServer(mcpserver.ServerConfig{
		Policy: mcpserver.PolicyConfig{
			AllowDirs:      opts.allowDirs,
			AllowAnyPath:   opts.allowAnyPath,
			SnapshotDir:    opts.snapshotDir,
			AllowRemote:    opts.allowRemote,
			MaxOutputBytes: opts.maxOutputBytes,
			MaxConcurrent:  opts.maxConcurrent,
		},
	}, newMCPBackend())
}
