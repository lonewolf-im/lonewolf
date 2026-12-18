modules_enabled = { "carbons", "disco", "roster", "saslauth", "tls", "version" }

authentication = "internal_hashed"
log = { info = "*console" }

ssl = {
	certificate = "/etc/prosody/certificate-prosody.pem";
	key = "/etc/prosody/private-key-prosody.pem";
	cafile = "/etc/prosody/trust-anchors.pem";
	capath = false;
}
c2s_require_encryption = true
s2s_require_encryption = true
s2s_secure_auth = true

-- The names of Lonewolf are in /etc/hosts, and every other name must fail.
unbound = { hoststxt = true; resolvconf = true }

VirtualHost "prosody.test"

Component "conference.prosody.test" "muc"
