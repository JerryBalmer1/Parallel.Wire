//go:build windows

package api

import (
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestListenDirACL(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sub")
	ln, err := Listen(filepath.Join(dir, "w.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	checkOnlyCurrentUser(t, dir)

	// A pre-existing directory must be left exactly as found: same SDDL (owner,
	// control flags, DACL) before and after. Fails if secureDir touches it.
	dir2 := t.TempDir()
	child := filepath.Join(dir2, "child.txt")
	if err := os.WriteFile(child, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	before, beforeChild := sddl(t, dir2), sddl(t, child)
	ln2, created, err := ListenDir(filepath.Join(dir2, "w.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln2.Close()
	if created {
		t.Fatal("ListenDir reported creating a pre-existing directory")
	}
	if after := sddl(t, dir2); after != before {
		t.Fatalf("pre-existing directory ACL changed: before %s after %s", before, after)
	}
	if after := sddl(t, child); after != beforeChild {
		t.Fatalf("child of pre-existing directory ACL changed: before %s after %s", beforeChild, after)
	}
	if sd, _ := windows.GetNamedSecurityInfo(dir2, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION); sd != nil {
		if ctl, _, _ := sd.Control(); ctl&windows.SE_DACL_PROTECTED != 0 {
			t.Fatal("pre-existing directory must not get a protected DACL")
		}
	}
}

func sddl(t *testing.T, path string) string {
	t.Helper()
	sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT,
		windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatal(err)
	}
	return sd.String()
}

func checkOnlyCurrentUser(t *testing.T, dir string) {
	t.Helper()
	sd, err := windows.GetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatal(err)
	}
	ctl, _, err := sd.Control()
	if err != nil {
		t.Fatal(err)
	}
	if ctl&windows.SE_DACL_PROTECTED == 0 {
		t.Fatalf("DACL of %s is not protected (control %#x)", dir, ctl)
	}
	acl, _, err := sd.DACL()
	if err != nil || acl == nil {
		t.Fatalf("DACL: %v %v", acl, err)
	}
	if n := acl.AceCount; n != 1 {
		t.Fatalf("want exactly 1 ACE, got %d", n)
	}
	var ace *windows.ACCESS_ALLOWED_ACE
	if err := windows.GetAce(acl, 0, &ace); err != nil {
		t.Fatal(err)
	}
	if ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
		t.Fatalf("ace type %d", ace.Header.AceType)
	}
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
	if !windows.EqualSid(sid, tu.User.Sid) {
		t.Fatalf("ACE SID %v is not the current user %v", sid, tu.User.Sid)
	}
}
