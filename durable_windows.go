package remotewrite

// Windows does not support syncing a directory handle. Record files are synced
// before they are renamed into the spool; see DurableClient.writeRecord.
func syncDirBestEffort(string) error { return nil }
