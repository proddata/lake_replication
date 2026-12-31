"""Consume one resource on the installed probe's private tmpfs, with hard bounds."""
import errno
import json
import os
from pathlib import Path
import sys


def compete(resource):
    mount = Path('/spill-budget')
    space = os.statvfs(mount)
    capacity = space.f_blocks * space.f_frsize
    if (resource not in ('byte', 'inode') or not os.path.ismount(mount)
            or capacity != 8 << 20 or space.f_files != 512
            or not any(line.split()[1:3] == [str(mount), 'tmpfs']
                       for line in Path('/proc/mounts').read_text().splitlines())):
        raise RuntimeError('expected the private 8 MiB, 512 inode spill tmpfs')
    directory = mount / 'competitor'
    directory.mkdir(mode=0o700)
    try:
        if resource == 'byte':
            with (directory / 'blocks').open('xb', buffering=0) as output:
                for _ in range(space.f_blocks + 1):
                    output.write(b'x' * space.f_frsize)
        else:
            for i in range(space.f_files + 1):
                (directory / str(i)).touch(exist_ok=False)
    except OSError as error:
        if error.errno != errno.ENOSPC:
            raise
        after = os.statvfs(mount)
        print(json.dumps(dict(errno=error.errno, capacity=capacity, inodes=space.f_files,
                              free_bytes=after.f_bavail * after.f_frsize, free_inodes=after.f_favail)))
        return
    raise RuntimeError('competitor did not encounter ENOSPC')


if __name__ == '__main__':
    compete(sys.argv[1])
