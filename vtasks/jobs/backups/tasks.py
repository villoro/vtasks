from vtasks.jobs.backups.models import BackupTask
# from vtasks.jobs.backups.models import CopyTask

COPY_TASKS = [
    # CopyTask(
    #     origin="/Aplicaciones/KeePass/General.kdbx",
    #     destination="/Casa/KeePass/Arnau.kdbx",
    # ),
    # CopyTask(
    #     origin="/Aplicaciones/KeePass/General.kdbx",
    #     destination="/KeePass Cocco/Arnau.kdbx",
    # ),
]

BACKUP_TASKS = [
    # BackupTask(path="/Aplicaciones/FreeFileSync", regex=r"[\w\s]+\.ffs_gui"),
    # BackupTask(path="/Aplicaciones/KeePass", regex=r"[\w\s]+\.kdbx"),
    BackupTask(path="/Casa/KeePass", regex=r"[\w\s]+\.kdbx"),
    BackupTask(path="/KeePass Cocco", regex=r"[\w\s]+\.kdbx"),
]
