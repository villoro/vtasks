from vtasks.jobs.backups.models import BackupTask
# from vtasks.jobs.backups.models import CopyTask

# Locations are 'provider:path'. MEGA can only be used as origin (read only).
# Disabled until the shared KeePass folder can be read from MEGA.
COPY_TASKS = [
    # CopyTask(
    #     origin="mega:KeePass/Arnau.kdbx",
    #     destination="dropbox:/Casa/KeePass/Arnau.kdbx",
    # ),
    # CopyTask(
    #     origin="mega:KeePass/Arnau.kdbx",
    #     destination="dropbox:/KeePass Cocco/Arnau.kdbx",
    # ),
]

BACKUP_TASKS = [
    # BackupTask(path="/Aplicaciones/FreeFileSync", regex=r"[\w\s]+\.ffs_gui"),
    # BackupTask(path="/Aplicaciones/KeePass", regex=r"[\w\s]+\.kdbx"),
    BackupTask(path="/Casa/KeePass", regex=r"[\w\s]+\.kdbx"),
    BackupTask(path="/KeePass Cocco", regex=r"[\w\s]+\.kdbx"),
]
