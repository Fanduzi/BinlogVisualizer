package binlogviz

import (
	"os"
	"os/exec"
	"testing"
)

// e2eDatadirPrefix is "<container>:" when the server runs in a container.
func e2eDatadirPrefix() string { return os.Getenv("BINLOGVIZ_E2E_DATADIR_PREFIX") }

// e2eRemoteHost is the loopback address of the container's published port.
func e2eRemoteHost() string {
	port := os.Getenv("BINLOGVIZ_E2E_PORT")
	if port == "" {
		port = "3306"
	}
	return "127.0.0.1:" + port
}

// e2eCopy copies a binlog out of the server's datadir. The root-only datadir
// on the MySQL 8.0 CI runner needs sudo, which the runner grants without a password.
func e2eCopy(t *testing.T, src, dst string) {
	t.Helper()
	if prefix := e2eDatadirPrefix(); prefix != "" {
		if out, err := exec.Command("docker", "cp", prefix+src, dst).CombinedOutput(); err != nil {
			t.Fatalf("docker cp %s: %v\n%s", src, err, out)
		}
		if out, err := exec.Command("chmod", "a+r", dst).CombinedOutput(); err != nil {
			t.Fatalf("chmod %s: %v\n%s", dst, err, out)
		}
		return
	}
	sudo := false
	if out, err := exec.Command("cp", src, dst).CombinedOutput(); err != nil {
		if sudoOut, sudoErr := exec.Command("sudo", "cp", src, dst).CombinedOutput(); sudoErr != nil {
			t.Fatalf("cp %s: %v\n%s\n%s", src, err, out, sudoOut)
		}
		sudo = true
	}
	chmod := []string{"chmod", "a+r", dst}
	if sudo {
		chmod = append([]string{"sudo"}, chmod...)
	}
	if out, err := exec.Command(chmod[0], chmod[1:]...).CombinedOutput(); err != nil {
		t.Fatalf("chmod %s: %v\n%s", dst, err, out)
	}
}
