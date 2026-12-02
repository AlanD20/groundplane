package remoteagentsetup

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

type certificate struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func provisionCertificates(dir string, name string) error {
	runtimeCA, err := issueCertificate(dir, "runtime-ca", "Groundplane Remote Agent runtime CA", true, nil)
	if err != nil {
		return err
	}
	if _, err := issueCertificate(dir, "enrollment-ca", "Groundplane Remote Agent enrollment CA", true, nil); err != nil {
		return err
	}
	if _, err := issueCertificate(dir, "runtime", name, false, &runtimeCA); err != nil {
		return err
	}
	_, err = issueCertificate(dir, "registration", name, false, nil)
	return err
}

func issueCertificate(dir, file, name string, ca bool, issuer *certificate) (certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return certificate{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return certificate{}, err
	}
	now := time.Now().UTC()
	template := &x509.Certificate{
		SerialNumber: serial.Add(serial, big.NewInt(1)), Subject: pkix.Name{CommonName: name},
		NotBefore: now.Add(-5 * time.Minute), NotAfter: now.AddDate(5, 0, 0),
		BasicConstraintsValid: true, IsCA: ca, KeyUsage: x509.KeyUsageDigitalSignature,
	}
	if ca {
		template.KeyUsage |= x509.KeyUsageCertSign | x509.KeyUsageCRLSign
		template.MaxPathLenZero = true
	} else {
		template.NotAfter = now.AddDate(1, 0, 0)
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		if ip := net.ParseIP(name); ip != nil {
			template.IPAddresses = []net.IP{ip}
		} else {
			template.DNSNames = []string{name}
		}
	}
	parent, signer := template, key
	if issuer != nil {
		parent, signer = issuer.cert, issuer.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, signer)
	if err != nil {
		return certificate{}, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return certificate{}, err
	}
	if err := writeSynced(filepath.Join(dir, file+".pem"), pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: der,
	})); err != nil {
		return certificate{}, err
	}
	if file == "runtime-ca" {
		return certificate{cert, key}, nil
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return certificate{}, err
	}
	err = writeSynced(filepath.Join(dir, file+"-key.pem"), pem.EncodeToMemory(&pem.Block{
		Type: "PRIVATE KEY", Bytes: private,
	}))
	return certificate{cert, key}, err
}

func writeSynced(path string, contents []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := file.Write(contents); err != nil {
		return err
	}
	return file.Sync()
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
