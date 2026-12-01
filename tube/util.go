package tube

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	//"runtime/debug"

	"github.com/glycerine/ipaddr"
)

// returns false if ctx has been cancelled, else true
func ctxLive(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	default:
		return true
	}
}

func fileExists(name string) bool {
	fi, err := os.Stat(name)
	if err != nil {
		return false
	}
	if fi.IsDir() {
		return false
	}
	return true
}

func fileSize(name string) (int64, error) {
	fi, err := os.Stat(name)
	if err != nil {
		return -1, err
	}
	return fi.Size(), nil
}

func removeFiles(pattern string) {
	matches, err := filepath.Glob(pattern)
	panicOn(err)
	for _, filePath := range matches {
		os.Remove(filePath)
	}
}

func copyFile(dst, src string) error {
	sourceFile, err := os.Open(src)
	panicOn(err)
	defer sourceFile.Close()

	destFile, err := os.Create(dst)
	panicOn(err)
	defer destFile.Close()

	// Copy the contents from source to destination.
	_, err = io.Copy(destFile, sourceFile)
	panicOn(err)
	return nil
}

// DefaultTupConfig is the cluster configuration shared by tup, hermup, and zup.
const DefaultTupConfig = "tup.default.config"

// LoadFromDiskTubeConfig reads the named client's .default.config file.
func LoadFromDiskTubeConfig(configName string, quiet, useSimNet, isTest bool) (*TubeConfig, error) {
	return loadTubeClientConfig(configName, "", configName+".default.config", quiet, useSimNet, isTest)
}

// LoadTubeClientConfig reads a production client's zlisp configuration. An
// empty path selects tup.default.config for hermup and zup, or
// <configName>.default.cfg for other clients, in Tube's configuration directory.
func LoadTubeClientConfig(configName, path string) (cfg *TubeConfig, err error) {
	// Production config assertions report invalid settings by panicking. CLI
	// callers need a diagnostic and exit status for those input errors.
	defer func() {
		if cause := recover(); cause != nil {
			switch problem := cause.(type) {
			case runtime.Error:
				panic(problem)
			case error:
				err = fmt.Errorf("loading %s configuration: %w", configName, problem)
			case string:
				err = fmt.Errorf("loading %s configuration: %s", configName, problem)
			default:
				panic(cause)
			}
		}
	}()
	defaultFile := configName + ".default.cfg"
	if configName == "hermup" || configName == "zup" {
		defaultFile = DefaultTupConfig
	}
	return loadTubeClientConfig(configName, path, defaultFile, false, false, false)
}

func loadTubeClientConfig(configName, path, defaultFile string, quiet, useSimNet, isTest bool) (*TubeConfig, error) {
	useDefault := path == ""
	if useDefault {
		path = filepath.Join(GetConfigDir(), defaultFile)
	}
	by, err := os.ReadFile(path)
	if useDefault && os.IsNotExist(err) {
		fd, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return nil, err
		}
		template := &TubeConfig{
			MyName:          configName + "_" + CryRand15B(),
			PeerServiceName: TUBE_CLIENT,
		}
		_, err = fmt.Fprintln(fd, template.SexpString(nil))
		closeErr := fd.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		return nil, fmt.Errorf("created config template in %q; complete it before starting %s", path, configName)
	}
	if err != nil {
		return nil, err
	}
	vv("using config file: '%v'", path)

	cfg, err := NewTubeConfigFromSexpString(string(by), nil)
	if err != nil {
		return nil, fmt.Errorf("loading %s: %w", path, err)
	}

	cfg.MyName = configName + "_" + CryRand15B()
	cfg.PeerServiceName = TUBE_CLIENT

	myHost := ipaddr.GetExternalIP()
	myPort := ipaddr.GetAvailPort()
	cfg.RpcCfg.ServerAddr = fmt.Sprintf("%v:%v", myHost, myPort)

	// set up our config
	cfg.Init(quiet, isTest)

	cfg.UseSimNet = useSimNet

	cfg.RpcCfg.TCPonly_no_TLS = cfg.TCPonly_no_TLS
	cfg.RpcCfg.ServerAutoCreateClientsToDialOtherServers = true
	cfg.RpcCfg.QuietTestMode = quiet

	cfg.ClientProdConfigSaneOrPanic()

	cfg.ConvertToExternalAddr()

	return cfg, nil
}
