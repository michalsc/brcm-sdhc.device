#ifndef __HARDWARE_H
#define __HARDWARE_H

#include "sdcard.h"

/*
    Finds the hardware in the device tree and stores what the driver needs in SDCardBase: the registers of the SD
    controllers, of the system timer, the mailbox and the GPIO controller, and the activity LED. An address that was not found
    stays NULL, and so does that of the GPIO controller if the pins of the SD card are not free.

    Needs version 2 of devicetree.resource.
*/
void find_hardware(struct SDCardBase *SDCardBase, APTR DeviceTreeBase);

/* Connects the pins of the SD card to the controller which the driver uses, and makes the pin of the LED an output */
void set_up_pins(struct SDCardBase *SDCardBase);

/* Switches the activity LED, if there is one */
void led(int on, struct SDCardBase *SDCardBase);

#endif /* __HARDWARE_H */
