// Query the configured allocator, not the kernel page size of the packaging host.
#include <stddef.h>
#include <stdio.h>

extern int mallctl(const char *, void *, size_t *, void *, size_t);

int main(void)
{
    const char *version = NULL;
    size_t page = 0;
    size_t versionSize = sizeof(version);
    size_t pageSize = sizeof(page);
    if (mallctl("version", &version, &versionSize, NULL, 0) ||
        mallctl("arenas.page", &page, &pageSize, NULL, 0)) {
        return 1;
    }
    printf("%s %zu\n", version, page);
    return 0;
}
