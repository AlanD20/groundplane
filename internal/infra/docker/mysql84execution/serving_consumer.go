package mysql84execution

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"database/sql"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/go-sql-driver/mysql"
)

const mysqlServingConsumerProbeTimeout = 5 * time.Second
const maximumMySQLServingConsumerDatabases = 12

// ServingConsumerProbe selects one reviewed Attach owner and its exact
// database grant set on an independently attested private endpoint.
type ServingConsumerProbe struct {
	Address                            netip.Addr
	ServerVersion, ServerUUID, Account string
	Databases                          []string
	CertificateSHA256                  [sha256.Size]byte
}

// ProbeServingConsumer authenticates once, verifies the exact MySQL instance
// and grants, and selects every reviewed database.
func ProbeServingConsumer(ctx context.Context, input ServingConsumerProbe, password []byte) error {
	if ctx == nil || !validServingConsumerProbe(input, password) {
		return invalidMySQLServingConsumer()
	}
	ctx, cancel := context.WithTimeout(ctx, mysqlServingConsumerProbeTimeout)
	defer cancel()
	address := netip.AddrPortFrom(input.Address, 3306).String()
	config := mysql.NewConfig()
	config.User, config.Passwd, config.DBName = input.Account, string(password), input.Databases[0]
	defer func() { config.Passwd = "" }()
	config.Net, config.Addr = "tcp", address
	config.AllowNativePasswords = false
	// MySQL's bootstrap certificate has no deployment CA. Authenticate the
	// exact leaf read from the adopted data inode before MySQL sends a password.
	config.TLS = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			now := time.Now()
			if len(state.PeerCertificates) == 0 ||
				sha256.Sum256(state.PeerCertificates[0].Raw) != input.CertificateSHA256 ||
				now.Before(state.PeerCertificates[0].NotBefore) ||
				!now.Before(state.PeerCertificates[0].NotAfter) {
				return invalidMySQLServingConsumer()
			}
			return nil
		}}
	config.Timeout, config.ReadTimeout, config.WriteTimeout = mysqlServingConsumerProbeTimeout, mysqlServingConsumerProbeTimeout, mysqlServingConsumerProbeTimeout
	config.MaxAllowedPacket = 64 << 10
	config.Logger = &mysql.NopLogger{}
	config.DialFunc = func(ctx context.Context, network, requested string) (net.Conn, error) {
		if network != "tcp" || requested != address {
			return nil, invalidMySQLServingConsumer()
		}
		return new(net.Dialer).DialContext(ctx, "tcp4", address)
	}
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return invalidMySQLServingConsumer()
	}
	pool := sql.OpenDB(connector)
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	pool.SetMaxIdleConns(0)
	connection, err := pool.Conn(ctx)
	if err != nil {
		return invalidMySQLServingConsumer()
	}
	defer connection.Close()
	if err := inspectServingConsumerSession(ctx, connection, input); err != nil {
		return invalidMySQLServingConsumer()
	}
	return ctx.Err()
}

func validServingConsumerProbe(input ServingConsumerProbe, password []byte) bool {
	if !input.Address.Is4() || !input.Address.IsPrivate() || !mysql84protocol.ValidGeneratedIdentity(input.Account) ||
		input.CertificateSHA256 == ([sha256.Size]byte{}) ||
		mysql84protocol.ValidateObservedServerVersion(
			input.ServerVersion,
		) != nil || !mysql84protocol.ValidInstanceUUID(input.ServerUUID) ||
		len(
			input.Databases,
		) == 0 || len(input.Databases) > maximumMySQLServingConsumerDatabases || input.Databases[0] != input.Account ||
		len(password) == 0 || len(password) > 1024 || !utf8.Valid(password) {
		return false
	}
	for _, character := range password {
		if character < 0x20 || character == 0x7f {
			return false
		}
	}
	for index, name := range input.Databases {
		if !mysql84protocol.ValidGeneratedIdentity(name) || slices.Contains(input.Databases[:index], name) {
			return false
		}
	}
	return true
}

const mysqlServingConsumerIdentity = "SELECT @@GLOBAL.server_uuid, VERSION(), CURRENT_USER(), CURRENT_ROLE(), DATABASE(), " +
	"@@GLOBAL.read_only, @@GLOBAL.super_read_only, @@GLOBAL.partial_revokes"

func inspectServingConsumerSession(ctx context.Context, conn *sql.Conn, input ServingConsumerProbe) error {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var uuid, version, account, roles, database string
	var readonly, superReadonly, partialRevokes bool
	if err := tx.QueryRowContext(ctx, mysqlServingConsumerIdentity).
		Scan(&uuid, &version, &account, &roles, &database, &readonly, &superReadonly, &partialRevokes); err != nil {
		return err
	}
	if uuid != input.ServerUUID || version != input.ServerVersion || account != input.Account+"@%" || roles != "NONE" ||
		database != input.Databases[0] || readonly || superReadonly {
		return invalidMySQLServingConsumer()
	}
	rows, err := tx.QueryContext(ctx, "SHOW GRANTS")
	if err != nil {
		return err
	}
	var grants []string
	for rows.Next() {
		var grant string
		if len(grants) > len(input.Databases) || rows.Scan(&grant) != nil || len(grant) > 1024 {
			return errs.WrapJoined(errs.KindStateConflict, invalidMySQLServingConsumer(), rows.Close())
		}
		grants = append(grants, grant)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !matchesServingConsumerGrants(input, grants, partialRevokes) {
		return invalidMySQLServingConsumer()
	}
	for _, expected := range input.Databases[1:] {
		// The input accepts only Groundplane-generated identifiers.
		if _, err := tx.ExecContext(ctx, "USE `"+expected+"`"); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database); err != nil || database != expected {
			return invalidMySQLServingConsumer()
		}
	}
	return tx.Rollback()
}

func matchesServingConsumerGrants(input ServingConsumerProbe, grants []string, partialRevokes bool) bool {
	if len(grants) != len(input.Databases)+1 {
		return false
	}
	account := " TO `" + input.Account + "`@`%`"
	expected := make(map[string]bool, len(input.Databases))
	for _, database := range input.Databases {
		if !partialRevokes {
			database = strings.ReplaceAll(database, "_", "\\_")
		}
		expected["`"+database+"`.*"] = true
	}
	usage := false
	for _, grant := range grants {
		if grant == "GRANT USAGE ON *.*"+account && !usage {
			usage = true
			continue
		}
		statement, exactAccount := strings.CutSuffix(grant, account)
		rights, target, found := strings.Cut(strings.TrimPrefix(statement, "GRANT "), " ON ")
		if !exactAccount || !strings.HasPrefix(statement, "GRANT ") || !found || !expected[target] ||
			!fullMySQLDatabasePrivileges(rights) {
			return false
		}
		delete(expected, target)
	}
	return usage && len(expected) == 0
}

func fullMySQLDatabasePrivileges(rights string) bool {
	if rights == "ALL PRIVILEGES" {
		return true
	}
	want := []string{"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "REFERENCES", "INDEX", "ALTER",
		"CREATE TEMPORARY TABLES", "LOCK TABLES", "EXECUTE", "CREATE VIEW", "SHOW VIEW", "CREATE ROUTINE", "ALTER ROUTINE", "EVENT", "TRIGGER"}
	actual := strings.Split(rights, ", ")
	slices.Sort(actual)
	slices.Sort(want)
	return slices.Equal(actual, want)
}

func invalidMySQLServingConsumer() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL serving consumer could not verify the exact database login and grants",
	)
}
