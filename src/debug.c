#include <common/compiler.h>
#include <proto/exec.h>
#include "sdcard.h"

static void putch_rpc(REGARG(UBYTE data, "d0"), REGARG(APTR ignore, "a3"))
{
    (void)ignore;

    *(UBYTE*)0xbfff04 = data;
    asm volatile("move.l 4.w, a6; jsr -516(a6)"::"d"(data):"a6");
}

struct PutCharData {
    int position;
    char buffer[256];
};

static void putch(REGARG(UBYTE data, "d0"), REGARG(struct PutCharData* chdata, "a3"))
{
    chdata->buffer[chdata->position++] = data;
    /*
        Emu68 prints the string up to its NUL. A full buffer is handed over one
        byte early and terminated, otherwise the output ran past the buffer into
        whatever followed it on the stack (garbage every 256 characters).
    */
    if (data == 0 || chdata->position == sizeof(chdata->buffer) - 1) {
        chdata->buffer[chdata->position] = 0;
        *(char**)0xbfff04 = chdata->buffer;
        chdata->position = 0;
    }
}

void kprintf(REGARG(const char * msg, "a0"), REGARG(void * args, "a1"), REGARG(struct SDCardBase *SDCardBase, "a3")) 
{
    struct ExecBase *SysBase = *(struct ExecBase **)4UL;
    if (SDCardBase != NULL && SDCardBase->sd_UseRawPutChar) {
        RawDoFmt(msg, args, (APTR)putch_rpc, NULL);
    } else {
        struct PutCharData data;
        data.position = 0;
        RawDoFmt(msg, args, (APTR)putch, (APTR)&data);
    }
}
