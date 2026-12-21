package duty

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
)

func TestDefinitionsWellFormed(t *testing.T) {
	require.Len(t, All(), 51)
	ids := make(map[ID]struct{})
	for _, d := range All() {
		require.True(t, validID(string(d.ID)), "%q", d.ID)
		require.LessOrEqual(t, len(d.ID), maxIDLen, "%q", d.ID)
		require.NotContains(t, ids, d.ID, "duplicate ID")
		ids[d.ID] = struct{}{}
		require.NotEmpty(t, d.DisplayName, "%q", d.ID)
		require.NotEmpty(t, d.Description, "%q", d.ID)
		require.True(t, strings.HasSuffix(d.Description, "."), "%q description must end with a period", d.ID)
		require.Contains(t, []Domain{DomainFinance, DomainIdentity, DomainSecurity, DomainSoftwareDelivery}, d.Domain, "%q", d.ID)
		require.False(t, d.Retired, "%q", d.ID)
	}
}

func TestConstantsMatchDefinitions(t *testing.T) {
	// Every constant has a definition and no two constants share a value.
	consts := []ID{
		VendorCreateDraft, VendorActivate, VendorPaymentInstructionsChange, VendorPaymentInstructionsVerify,
		PaymentPrepare, PaymentAuthorize, PaymentRelease, JournalEntryPrepare, JournalEntryApprove,
		PurchaseOrderCreate, PurchaseOrderApprove, InvoiceRecord, InvoiceApprove,
		VendorChange, VendorBankAccountChange, GoodsReceiptRecord, VendorInvoiceCreate, VendorInvoiceApprove,
		PaymentCreate, PaymentApprove, JournalEntryCreate, BankReconciliationPerform,
		WorkerRecordChange, WorkerCompensationChange, WorkerBankAccountChange, PayrollRun,
		AccessRequestSubmit, AccessRequestApprove, EntitlementAssign, AccessCertify,
		UserAccountCreate, UserCredentialReset, GroupMembershipChange, UserAccessAssign, AdminRoleAssign,
		RoleDefinitionChange, AppIntegrationChange, ApprovalWorkflowChange,
		AuditLogConfigure, SecurityPolicyChange, SecurityPolicyApprove,
		SoftwareChangeAuthor, SoftwareChangeApprove, SoftwareChangeMerge, ReleaseDeploy,
		ChangeControlBypass, ChangeControlModify, DeploymentControlModify,
		SystemChangeCreate, SystemChangeApprove, SystemChangeDeploy,
	}
	require.Len(t, consts, len(All()))
	seen := make(map[ID]struct{})
	for _, c := range consts {
		require.NotContains(t, seen, c, "duplicate constant value")
		seen[c] = struct{}{}
		require.True(t, Known(string(c)), "%q has no definition", c)
	}
}

func TestDomainCounts(t *testing.T) {
	counts := make(map[Domain]int)
	for _, d := range All() {
		counts[d.Domain]++
	}
	require.Equal(t, map[Domain]int{
		DomainFinance:          26,
		DomainIdentity:         12,
		DomainSecurity:         3,
		DomainSoftwareDelivery: 10,
	}, counts)
}

// TestIDsArePermanent fails when an ID is edited, removed or reordered. IDs
// are permanent wire values: never change or reuse one. To retire a duty set
// Retired on its Definition; to add one, append to the end of its domain.
func TestIDsArePermanent(t *testing.T) {
	want := []string{
		"vendor.create_draft",
		"vendor.activate",
		"vendor_payment_instructions.change",
		"vendor_payment_instructions.verify",
		"payment.prepare",
		"payment.authorize",
		"payment.release",
		"journal_entry.prepare",
		"journal_entry.approve",
		"purchase_order.create",
		"purchase_order.approve",
		"invoice.record",
		"invoice.approve",
		"vendor.change",
		"vendor_bank_account.change",
		"goods_receipt.record",
		"vendor_invoice.create",
		"vendor_invoice.approve",
		"payment.create",
		"payment.approve",
		"journal_entry.create",
		"bank_reconciliation.perform",
		"worker_record.change",
		"worker_compensation.change",
		"worker_bank_account.change",
		"payroll.run",
		"access_request.submit",
		"access_request.approve",
		"entitlement.assign",
		"access.certify",
		"user_account.create",
		"user_credential.reset",
		"group_membership.change",
		"user_access.assign",
		"admin_role.assign",
		"role_definition.change",
		"app_integration.change",
		"approval_workflow.change",
		"audit_log.configure",
		"security_policy.change",
		"security_policy.approve",
		"software_change.author",
		"software_change.approve",
		"software_change.merge",
		"release.deploy",
		"change_control.bypass",
		"change_control.modify",
		"deployment_control.modify",
		"system_change.create",
		"system_change.approve",
		"system_change.deploy",
	}
	var got []string
	for _, d := range All() {
		got = append(got, string(d.ID))
	}
	require.Equal(t, want, got)
}

func TestLookupAndKnown(t *testing.T) {
	d, ok := Lookup("payment.release")
	require.True(t, ok)
	require.Equal(t, PaymentRelease, d.ID)
	require.Equal(t, DomainFinance, d.Domain)
	require.Equal(t, "Release payment", d.DisplayName)

	d, ok = Lookup(string(UserCredentialReset))
	require.True(t, ok)
	require.Equal(t, DomainIdentity, d.Domain)

	for _, id := range []string{"", "payment", "Payment.Release", " payment.release", "payment.release ", "custom.duty"} {
		_, ok := Lookup(id)
		require.False(t, ok, "%q", id)
		require.False(t, Known(id), "%q", id)
	}
	require.True(t, Known("vendor.change"))
}

func TestAllReturnsCopy(t *testing.T) {
	first := All()
	first[0].DisplayName = "changed"
	first[0].ID = "x.y"
	first[1] = Definition{}
	second := All()
	require.Equal(t, VendorCreateDraft, second[0].ID)
	require.NotEqual(t, "changed", second[0].DisplayName)
	require.Equal(t, VendorActivate, second[1].ID)
	d, ok := Lookup("vendor.create_draft")
	require.True(t, ok)
	require.NotEqual(t, "changed", d.DisplayName)
}

func TestBuildersAcceptID(t *testing.T) {
	m := Exact(VendorChange, "Vendor admin")
	require.Equal(t, "vendor.change", m.GetDutyId())
	require.Equal(t, v2.DutyMappingPrecision_DUTY_MAPPING_PRECISION_EXACT, m.GetPrecision())
	require.Equal(t, "Vendor admin", m.GetDescription())

	i := Inclusive(UserCredentialReset)
	require.Equal(t, "user_credential.reset", i.GetDutyId())
	require.Equal(t, v2.DutyMappingPrecision_DUTY_MAPPING_PRECISION_INCLUSIVE, i.GetPrecision())

	require.NoError(t, Validate(annotation(Exact(VendorChange), Inclusive(PaymentRelease))))
	// Plain strings, including IDs outside the list, keep working.
	require.Equal(t, "vendor.change", Exact("vendor.change").GetDutyId())
	require.NoError(t, Validate(annotation(Exact("custom_thing.do"))))
}
