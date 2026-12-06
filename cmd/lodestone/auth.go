package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/rattnak/lodestone/internal/auth"
)

// authFlag registers -auth-token-file on fs. The returned function loads the
// token after fs.Parse; it yields "" (auth off) when the flag was not given.
// The token is read from a file, never a flag value, so it stays out of the
// process list.
func authFlag(fs *flag.FlagSet) (load func() (token, path string, err error)) {
	path := fs.String("auth-token-file", "", "file holding the shared auth token (make one with `lodestone auth-token`); empty disables auth")
	return func() (string, string, error) {
		if *path == "" {
			return "", "", nil
		}
		tok, err := auth.LoadTokenFile(*path)
		return tok, *path, err
	}
}

// runAuthToken creates a token file for the other commands to share.
func runAuthToken(args []string) error {
	if len(args) != 1 || args[0] == "" || args[0][0] == '-' {
		return fmt.Errorf("usage: lodestone auth-token <file>")
	}
	if _, err := auth.WriteTokenFile(args[0]); err != nil {
		if os.IsExist(err) {
			return fmt.Errorf("%s already exists; refusing to overwrite a token a cluster may be using", args[0])
		}
		return err
	}
	fmt.Fprintf(os.Stderr, "wrote a new token to %s (mode 600).\n"+
		"Give the same file to every node and client with -auth-token-file.\n"+
		"The token is not encrypted on the wire; see internal/auth for what that means.\n", args[0])
	return nil
}
