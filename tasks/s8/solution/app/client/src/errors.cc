// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "errors.h"

#include <cerrno>

#include "lmp.h"

namespace lattice {

int status_errno(int status) {
    switch (status) {
        case kStOK:
            return 0;
        case kStNoEnt:
            return ENOENT;
        case kStExists:
            return EEXIST;
        case kStNotDir:
            return ENOTDIR;
        case kStIsDir:
            return EISDIR;
        case kStInval:
            return EINVAL;
        case kStNotEmpty:
            return ENOTEMPTY;
        case kStBusy:
            return EBUSY;
        case kStStale:
            return ESTALE;
        case kStIO:
            return EIO;
        case kStRetry:
            return ETIMEDOUT;
        case kStConflict:
            return ETIMEDOUT;
        case kStNameTooLong:
            return ENAMETOOLONG;
        case kStPerm:
            return EPERM;
        case kStLoop:
            return EINVAL;
        case kStNoSession:
            return ESTALE;
        case kStNoSpace:
            return ENOSPC;
        case kStTransport:
            return ETIMEDOUT;
        default:
            return EIO;
    }
}

}  // namespace lattice
