//go:build windows

package api

import (
	"fmt"

	"golang.org/x/sys/windows"
)

// secureDir replaces the DACL of dir with a protected one (no inheritance from
// the parent) holding a single ACE that grants full control to the current
// user (the process token's user SID). The ACE is inheritable by child
// containers and objects, so files created inside inherit it (and only it).
// Callers must only use this on a directory they created themselves.
func secureDir(dir string) error {
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return fmt.Errorf("api: current user SID: %w", err)
	}
	ea := []windows.EXPLICIT_ACCESS{{
		AccessPermissions: windows.GENERIC_ALL,
		AccessMode:        windows.SET_ACCESS,
		Inheritance:       windows.SUB_CONTAINERS_AND_OBJECTS_INHERIT,
		Trustee: windows.TRUSTEE{
			TrusteeForm:  windows.TRUSTEE_IS_SID,
			TrusteeType:  windows.TRUSTEE_IS_USER,
			TrusteeValue: windows.TrusteeValueFromSID(tu.User.Sid),
		},
	}}
	acl, err := windows.ACLFromEntries(ea, nil)
	if err != nil {
		return fmt.Errorf("api: build ACL: %w", err)
	}
	err = windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil, nil, acl, nil)
	if err != nil {
		return fmt.Errorf("api: restrict %s to the current user: %w", dir, err)
	}
	return nil
}
