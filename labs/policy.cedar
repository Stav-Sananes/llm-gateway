// The lab's tool-call policy. It replaces the default one, which only knows the sql and fs servers.
// Cedar denies anything no policy permits.

// billing server: every tenant may use the billing tools, and only the ones we know.
@id("billing-tools")
permit (principal, action == Action::"call_tool", resource)
when {
  resource.server == "billing" &&
  ["list_invoices", "get_invoice", "get_invoice_customer", "update_invoice_note"]
    .contains(resource.name)
};
