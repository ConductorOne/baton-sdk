package duty

import (
	"slices"
	"sync"
)

// ID is a duty ID: the permanent wire value stored in a DutyMapping. Never
// change or reuse an ID. A duty whose meaning changes gets a new ID, and a
// retired duty keeps its ID so it stays resolvable.
//
// ID is a string type, so Exact and Inclusive accept it, and so does any
// plain string where the ID is not on the list.
type ID string

// Domain groups duties by the area of the business they belong to.
type Domain string

// The duty domains.
const (
	DomainFinance          Domain = "finance"
	DomainIdentity         Domain = "identity"
	DomainSecurity         Domain = "security"
	DomainSoftwareDelivery Domain = "software_delivery"
)

// Definition describes one duty on the list.
type Definition struct {
	// ID is the duty ID.
	ID ID
	// DisplayName is the short name shown to people.
	DisplayName string
	// Description is one sentence saying what the duty covers.
	Description string
	// Domain is the area of the business the duty belongs to.
	Domain Domain
	// Retired is true for a duty that is no longer offered. Its ID stays
	// valid and resolvable.
	Retired bool
}

// Finance duties.
const (
	// Prepare a draft vendor record without activating the vendor for use.
	VendorCreateDraft ID = "vendor.create_draft"

	// Activate a vendor record so the vendor is available for business transactions.
	VendorActivate ID = "vendor.activate"

	// Change the payment destination or instructions used to disburse funds to a vendor, without verifying those details.
	VendorPaymentInstructionsChange ID = "vendor_payment_instructions.change"

	// Verify the destination details used for vendor disbursements, rather than changing the payment instructions.
	VendorPaymentInstructionsVerify ID = "vendor_payment_instructions.verify"

	// Assemble a payment and its supporting details for authorization, without authorizing or releasing it.
	PaymentPrepare ID = "payment.prepare"

	// Authorize a prepared payment to proceed, without releasing the payment for execution.
	PaymentAuthorize ID = "payment.authorize"

	// Release an authorized payment for execution, distinct from preparing or authorizing it.
	PaymentRelease ID = "payment.release"

	// Draft an accounting journal entry for review, without approving the entry.
	JournalEntryPrepare ID = "journal_entry.prepare"

	// Approve a prepared accounting journal entry, distinct from drafting it.
	JournalEntryApprove ID = "journal_entry.approve"

	// Prepare a purchase order describing a proposed purchase, without approving it.
	PurchaseOrderCreate ID = "purchase_order.create"

	// Approve a prepared purchase order so the purchase can proceed.
	PurchaseOrderApprove ID = "purchase_order.approve"

	// Enter an invoice and its accounting details into the accounting process, without approving it.
	InvoiceRecord ID = "invoice.record"

	// Approve a recorded invoice for downstream processing, without authorizing or releasing a payment.
	InvoiceApprove ID = "invoice.approve"

	// Create a vendor or edit vendor master data, other than bank details.
	VendorChange ID = "vendor.change"

	// Change where a vendor's payments are sent.
	VendorBankAccountChange ID = "vendor_bank_account.change"

	// Record that ordered goods or services were received.
	GoodsReceiptRecord ID = "goods_receipt.record"

	// Enter a vendor bill or voucher in accounts payable, without approving it. Record invoice is not limited to vendor bills.
	VendorInvoiceCreate ID = "vendor_invoice.create"

	// Approve a vendor bill for payment, without authorizing or releasing the payment. Approve invoice is not limited to vendor bills.
	VendorInvoiceApprove ID = "vendor_invoice.approve"

	// Create a payment, payment run, manual check, or ad hoc payment. Prepare payment assembles details for authorization. Creation alone does not approve or release funds.
	PaymentCreate ID = "payment.create"

	// Approve a prepared payment, distinct from creating or releasing it.
	PaymentApprove ID = "payment.approve"

	// Create or post a manual journal entry, distinct from approving it.
	JournalEntryCreate ID = "journal_entry.create"

	// Match bank statements to the books.
	BankReconciliationPerform ID = "bank_reconciliation.perform"

	// Create a worker or change their job or personal record.
	WorkerRecordChange ID = "worker_record.change"

	// Change a worker's compensation.
	WorkerCompensationChange ID = "worker_compensation.change"

	// Change where another worker's pay goes. Changing only your own bank details does not count.
	WorkerBankAccountChange ID = "worker_bank_account.change"

	// Calculate and complete a payroll.
	PayrollRun ID = "payroll.run"
)

// Identity duties.
const (
	// Submit a request for access, without approving the request or provisioning access.
	AccessRequestSubmit ID = "access_request.submit"

	// Authorize an access request to proceed, distinct from submitting the request or assigning the entitlement.
	AccessRequestApprove ID = "access_request.approve"

	// Grant an entitlement to a recipient, distinct from requesting or approving that access.
	EntitlementAssign ID = "entitlement.assign"

	// Attest whether existing access remains appropriate during an access review, rather than granting new access.
	AccessCertify ID = "access.certify"

	// Create an account that can sign in.
	UserAccountCreate ID = "user_account.create"

	// Reset another person's password or sign-in factors.
	UserCredentialReset ID = "user_credential.reset" //nolint:gosec // duty ID, not a credential.

	// Add people to groups, granting whatever access their membership provides.
	GroupMembershipChange ID = "group_membership.change"

	// Assign roles, groups, or permissions to users inside an app.
	UserAccessAssign ID = "user_access.assign"

	// Grant administrator roles.
	AdminRoleAssign ID = "admin_role.assign"

	// Change what a role grants, distinct from assigning the role.
	RoleDefinitionChange ID = "role_definition.change"

	// Change SSO, provisioning, federation, or credentials for a connected app.
	AppIntegrationChange ID = "app_integration.change"

	// Change who must approve what, distinct from approving a request or transaction.
	ApprovalWorkflowChange ID = "approval_workflow.change"
)

// Security duties.
const (
	// Change how audit events are captured or retained, distinct from viewing the recorded events.
	AuditLogConfigure ID = "audit_log.configure"

	// Change sign-in, MFA, conditional access, or other access-control settings.
	SecurityPolicyChange ID = "security_policy.change"

	// Approve or activate a pending security change, distinct from making the change.
	SecurityPolicyApprove ID = "security_policy.approve"
)

// Software delivery duties.
const (
	// Create a software change for review, without approving or merging it.
	SoftwareChangeAuthor ID = "software_change.author"

	// Provide approval of a software change that satisfies the relevant change policy, without merging or deploying it.
	SoftwareChangeApprove ID = "software_change.approve"

	// Merge a software change into its target code line, distinct from approving the change or bypassing a gate.
	SoftwareChangeMerge ID = "software_change.merge"

	// Execute deployment of a software release to an environment; this action does not imply a production environment.
	ReleaseDeploy ID = "release.deploy"

	// Bypass a review or approval gate for a software change, rather than following the normal approved merge process.
	ChangeControlBypass ID = "change_control.bypass"

	// Change the review or approval controls governing software changes, rather than bypassing a gate for one change.
	ChangeControlModify ID = "change_control.modify"

	// Change a gate governing software deployments, distinct from executing a deployment under that gate.
	DeploymentControlModify ID = "deployment_control.modify"

	// Write code or configuration, or raise a change request, for a production system. Author software change covers changes for review, even without a production target.
	SystemChangeCreate ID = "system_change.create"

	// Approve a change for production, without creating or deploying it. Approve software change does not by itself imply approval for production.
	SystemChangeApprove ID = "system_change.approve"

	// Move a change into production. Deploy release covers software releases to any environment, including non-production.
	SystemChangeDeploy ID = "system_change.deploy"
)

// definitions is the list, in domain order and then the order the duties
// were added. Append new duties; never edit or remove an existing entry.
var definitions = []Definition{
	{
		ID:          VendorCreateDraft,
		DisplayName: "Create draft vendor",
		Description: "Prepare a draft vendor record without activating the vendor for use.",
		Domain:      DomainFinance,
	},
	{
		ID:          VendorActivate,
		DisplayName: "Activate vendor",
		Description: "Activate a vendor record so the vendor is available for business transactions.",
		Domain:      DomainFinance,
	},
	{
		ID:          VendorPaymentInstructionsChange,
		DisplayName: "Change vendor payment instructions",
		Description: "Change the payment destination or instructions used to disburse funds to a vendor, without verifying" +
			" those details.",
		Domain: DomainFinance,
	},
	{
		ID:          VendorPaymentInstructionsVerify,
		DisplayName: "Verify vendor payment instructions",
		Description: "Verify the destination details used for vendor disbursements, rather than changing the payment " +
			"instructions.",
		Domain: DomainFinance,
	},
	{
		ID:          PaymentPrepare,
		DisplayName: "Prepare payment",
		Description: "Assemble a payment and its supporting details for authorization, without authorizing or releasing " +
			"it.",
		Domain: DomainFinance,
	},
	{
		ID:          PaymentAuthorize,
		DisplayName: "Authorize payment",
		Description: "Authorize a prepared payment to proceed, without releasing the payment for execution.",
		Domain:      DomainFinance,
	},
	{
		ID:          PaymentRelease,
		DisplayName: "Release payment",
		Description: "Release an authorized payment for execution, distinct from preparing or authorizing it.",
		Domain:      DomainFinance,
	},
	{
		ID:          JournalEntryPrepare,
		DisplayName: "Prepare journal entry",
		Description: "Draft an accounting journal entry for review, without approving the entry.",
		Domain:      DomainFinance,
	},
	{
		ID:          JournalEntryApprove,
		DisplayName: "Approve journal entry",
		Description: "Approve a prepared accounting journal entry, distinct from drafting it.",
		Domain:      DomainFinance,
	},
	{
		ID:          PurchaseOrderCreate,
		DisplayName: "Create purchase order",
		Description: "Prepare a purchase order describing a proposed purchase, without approving it.",
		Domain:      DomainFinance,
	},
	{
		ID:          PurchaseOrderApprove,
		DisplayName: "Approve purchase order",
		Description: "Approve a prepared purchase order so the purchase can proceed.",
		Domain:      DomainFinance,
	},
	{
		ID:          InvoiceRecord,
		DisplayName: "Record invoice",
		Description: "Enter an invoice and its accounting details into the accounting process, without approving it.",
		Domain:      DomainFinance,
	},
	{
		ID:          InvoiceApprove,
		DisplayName: "Approve invoice",
		Description: "Approve a recorded invoice for downstream processing, without authorizing or releasing a payment.",
		Domain:      DomainFinance,
	},
	{
		ID:          VendorChange,
		DisplayName: "Create or change vendor",
		Description: "Create a vendor or edit vendor master data, other than bank details.",
		Domain:      DomainFinance,
	},
	{
		ID:          VendorBankAccountChange,
		DisplayName: "Change vendor bank details",
		Description: "Change where a vendor's payments are sent.",
		Domain:      DomainFinance,
	},
	{
		ID:          GoodsReceiptRecord,
		DisplayName: "Record goods receipt",
		Description: "Record that ordered goods or services were received.",
		Domain:      DomainFinance,
	},
	{
		ID:          VendorInvoiceCreate,
		DisplayName: "Enter vendor invoice",
		Description: "Enter a vendor bill or voucher in accounts payable, without approving it. Record invoice is not " +
			"limited to vendor bills.",
		Domain: DomainFinance,
	},
	{
		ID:          VendorInvoiceApprove,
		DisplayName: "Approve vendor invoice",
		Description: "Approve a vendor bill for payment, without authorizing or releasing the payment. Approve invoice is " +
			"not limited to vendor bills.",
		Domain: DomainFinance,
	},
	{
		ID:          PaymentCreate,
		DisplayName: "Create payment or payment run",
		Description: "Create a payment, payment run, manual check, or ad hoc payment. Prepare payment assembles details " +
			"for authorization. Creation alone does not approve or release funds.",
		Domain: DomainFinance,
	},
	{
		ID:          PaymentApprove,
		DisplayName: "Approve payment",
		Description: "Approve a prepared payment, distinct from creating or releasing it.",
		Domain:      DomainFinance,
	},
	{
		ID:          JournalEntryCreate,
		DisplayName: "Create journal entry",
		Description: "Create or post a manual journal entry, distinct from approving it.",
		Domain:      DomainFinance,
	},
	{
		ID:          BankReconciliationPerform,
		DisplayName: "Reconcile bank accounts",
		Description: "Match bank statements to the books.",
		Domain:      DomainFinance,
	},
	{
		ID:          WorkerRecordChange,
		DisplayName: "Hire or change worker",
		Description: "Create a worker or change their job or personal record.",
		Domain:      DomainFinance,
	},
	{
		ID:          WorkerCompensationChange,
		DisplayName: "Change worker pay",
		Description: "Change a worker's compensation.",
		Domain:      DomainFinance,
	},
	{
		ID:          WorkerBankAccountChange,
		DisplayName: "Change worker bank details",
		Description: "Change where another worker's pay goes. Changing only your own bank details does not count.",
		Domain:      DomainFinance,
	},
	{
		ID:          PayrollRun,
		DisplayName: "Run payroll",
		Description: "Calculate and complete a payroll.",
		Domain:      DomainFinance,
	},
	{
		ID:          AccessRequestSubmit,
		DisplayName: "Submit access request",
		Description: "Submit a request for access, without approving the request or provisioning access.",
		Domain:      DomainIdentity,
	},
	{
		ID:          AccessRequestApprove,
		DisplayName: "Approve access request",
		Description: "Authorize an access request to proceed, distinct from submitting the request or assigning the " +
			"entitlement.",
		Domain: DomainIdentity,
	},
	{
		ID:          EntitlementAssign,
		DisplayName: "Assign entitlement",
		Description: "Grant an entitlement to a recipient, distinct from requesting or approving that access.",
		Domain:      DomainIdentity,
	},
	{
		ID:          AccessCertify,
		DisplayName: "Certify access",
		Description: "Attest whether existing access remains appropriate during an access review, rather than granting new" +
			" access.",
		Domain: DomainIdentity,
	},
	{
		ID:          UserAccountCreate,
		DisplayName: "Create user account",
		Description: "Create an account that can sign in.",
		Domain:      DomainIdentity,
	},
	{
		ID:          UserCredentialReset,
		DisplayName: "Reset passwords or MFA",
		Description: "Reset another person's password or sign-in factors.",
		Domain:      DomainIdentity,
	},
	{
		ID:          GroupMembershipChange,
		DisplayName: "Change group membership",
		Description: "Add people to groups, granting whatever access their membership provides.",
		Domain:      DomainIdentity,
	},
	{
		ID:          UserAccessAssign,
		DisplayName: "Assign app access",
		Description: "Assign roles, groups, or permissions to users inside an app.",
		Domain:      DomainIdentity,
	},
	{
		ID:          AdminRoleAssign,
		DisplayName: "Assign admin roles",
		Description: "Grant administrator roles.",
		Domain:      DomainIdentity,
	},
	{
		ID:          RoleDefinitionChange,
		DisplayName: "Change role definitions",
		Description: "Change what a role grants, distinct from assigning the role.",
		Domain:      DomainIdentity,
	},
	{
		ID:          AppIntegrationChange,
		DisplayName: "Change app integrations",
		Description: "Change SSO, provisioning, federation, or credentials for a connected app.",
		Domain:      DomainIdentity,
	},
	{
		ID:          ApprovalWorkflowChange,
		DisplayName: "Change approval routing",
		Description: "Change who must approve what, distinct from approving a request or transaction.",
		Domain:      DomainIdentity,
	},
	{
		ID:          AuditLogConfigure,
		DisplayName: "Configure audit logging",
		Description: "Change how audit events are captured or retained, distinct from viewing the recorded events.",
		Domain:      DomainSecurity,
	},
	{
		ID:          SecurityPolicyChange,
		DisplayName: "Change security policy",
		Description: "Change sign-in, MFA, conditional access, or other access-control settings.",
		Domain:      DomainSecurity,
	},
	{
		ID:          SecurityPolicyApprove,
		DisplayName: "Approve security change",
		Description: "Approve or activate a pending security change, distinct from making the change.",
		Domain:      DomainSecurity,
	},
	{
		ID:          SoftwareChangeAuthor,
		DisplayName: "Author software change",
		Description: "Create a software change for review, without approving or merging it.",
		Domain:      DomainSoftwareDelivery,
	},
	{
		ID:          SoftwareChangeApprove,
		DisplayName: "Approve software change",
		Description: "Provide approval of a software change that satisfies the relevant change policy, without merging or " +
			"deploying it.",
		Domain: DomainSoftwareDelivery,
	},
	{
		ID:          SoftwareChangeMerge,
		DisplayName: "Merge software change",
		Description: "Merge a software change into its target code line, distinct from approving the change or bypassing a" +
			" gate.",
		Domain: DomainSoftwareDelivery,
	},
	{
		ID:          ReleaseDeploy,
		DisplayName: "Deploy release",
		Description: "Execute deployment of a software release to an environment; this action does not imply a production " +
			"environment.",
		Domain: DomainSoftwareDelivery,
	},
	{
		ID:          ChangeControlBypass,
		DisplayName: "Bypass change control",
		Description: "Bypass a review or approval gate for a software change, rather than following the normal approved " +
			"merge process.",
		Domain: DomainSoftwareDelivery,
	},
	{
		ID:          ChangeControlModify,
		DisplayName: "Modify change control",
		Description: "Change the review or approval controls governing software changes, rather than bypassing a gate for " +
			"one change.",
		Domain: DomainSoftwareDelivery,
	},
	{
		ID:          DeploymentControlModify,
		DisplayName: "Modify deployment control",
		Description: "Change a gate governing software deployments, distinct from executing a deployment under that gate.",
		Domain:      DomainSoftwareDelivery,
	},
	{
		ID:          SystemChangeCreate,
		DisplayName: "Create system change",
		Description: "Write code or configuration, or raise a change request, for a production system. Author software " +
			"change covers changes for review, even without a production target.",
		Domain: DomainSoftwareDelivery,
	},
	{
		ID:          SystemChangeApprove,
		DisplayName: "Approve system change",
		Description: "Approve a change for production, without creating or deploying it. Approve software change does not " +
			"by itself imply approval for production.",
		Domain: DomainSoftwareDelivery,
	},
	{
		ID:          SystemChangeDeploy,
		DisplayName: "Deploy to production",
		Description: "Move a change into production. Deploy release covers software releases to any environment, including" +
			" non-production.",
		Domain: DomainSoftwareDelivery,
	},
}

var (
	indexOnce sync.Once
	index     map[ID]Definition
)

// All returns every duty on the list, retired ones included, grouped by
// domain (finance, identity, security, software delivery) and in the order
// the duties were added. The result is a copy that the caller may modify.
func All() []Definition {
	return slices.Clone(definitions)
}

// Lookup returns the definition of the duty with the given ID. The match is
// exact: IDs differing in case or padding are not found.
func Lookup(id string) (Definition, bool) {
	indexOnce.Do(func() {
		index = make(map[ID]Definition, len(definitions))
		for _, d := range definitions {
			index[d.ID] = d
		}
	})
	d, ok := index[ID(id)]
	return d, ok
}

// Known reports whether id is on the list. A duty ID that is not on the
// list is still accepted by Validate, because a connector can be ahead of
// the list and the platform supports custom duties.
func Known(id string) bool {
	_, ok := Lookup(id)
	return ok
}
