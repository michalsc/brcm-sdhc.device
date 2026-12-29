#include <exec/types.h>
#include <proto/devicetree.h>
#include <resources/devicetree.h>

#include "sdcard.h"
#include "hardware.h"

/* Registers of the GPIO controller. GPFSEL has ten pins in each register, three bits for a pin */
#define GPIO_FSEL(pin)      (((pin) / 10) * 4)
#define GPIO_FSEL_SHIFT(pin) (((pin) % 10) * 3)
#define GPIO_FSEL_MASK      7
#define GPIO_FSEL_OUTPUT    1
#define GPIO_SET(pin)       (0x1c + ((pin) / 32) * 4)
#define GPIO_CLR(pin)       (0x28 + ((pin) / 32) * 4)
#define GPIO_PINS           54
#define GPIO_FIRST_CARD     48          /* the SD card is on this one and the five after it */
#define GPIO_LAST_CARD      53

/* The card's GPIOs 48 and 49 are in one GPFSEL register, the others in the next one */
#define GPIO_FSEL4          0x10
#define GPIO_FSEL5          0x14
#define GPIO_FSEL4_KEEP     0x00ffffff
#if USE_SDHOST
#define GPIO_FSEL4_SD       0x24000000  /* AF0 */
#define GPIO_FSEL5_SD       0x00000924
#else
#define GPIO_FSEL4_SD       0x3f000000  /* AF3 */
#define GPIO_FSEL5_SD       0x00000fff
#endif

/*
    PiStorm is connected to GPIOs 0 to 27, they are never touched. GPIOs 28 and 29 share the register for their
    function with pins of the bus, and Emu68 writes that register whenever the bus changes its direction. So the tree
    has them as reserved and their function is left to Emu68, which makes GPIO 29 an output. Their level can be changed
    without touching other pins.
*/
#define GPIO_FIRST_LEVEL    28
#define GPIO_LAST_LEVEL     29

/* The arguments in a gpios property: the pin and its flags */
#define GPIO_ARG_PIN        0
#define GPIO_ARG_FLAGS      1
#define GPIO_ARGS           2
#define GPIO_ACTIVE_LOW     1

/* The registers of the GPIO controller. They stay NULL if a pin of the SD card belongs to somebody else */
static void find_gpio(struct SDCardBase *SDCardBase, APTR DeviceTreeBase)
{
    APTR key = DT_FindKeyByCompatible(NULL, "brcm,bcm2835-gpio");

    for (ULONG pin = GPIO_FIRST_CARD; pin <= GPIO_LAST_CARD; pin++)
    {
        if (!DT_IsPinFree(key, pin))
            return;
    }

    DT_GetRegAddress(key, 0, &SDCardBase->sd_GPIO, NULL);
}

/*
    The activity LED: gpios = <&controller pin flags>. On some boards (3B, CM3) it is connected to the GPIO expander of
    the firmware, there the driver has no LED.
*/
static void find_led(struct SDCardBase *SDCardBase, APTR DeviceTreeBase)
{
    struct DTReference gpio;

    if (DT_GetReference(DT_OpenKey("/leds/led-act"), "gpios", "#gpio-cells", 0, &gpio) != DTERR_OK ||
        gpio.cells < GPIO_ARGS || !DT_IsCompatible(gpio.key, "brcm,bcm2835-gpio"))
        return;

    ULONG pin = gpio.args[GPIO_ARG_PIN];
    BOOL pin_free = DT_IsPinFree(gpio.key, pin) != 0;

    if (pin < GPIO_FIRST_LEVEL || pin >= GPIO_PINS || (!pin_free && pin > GPIO_LAST_LEVEL))
        return;

    SDCardBase->sd_LedPin = pin;
    SDCardBase->sd_LedPinFree = pin_free;
    SDCardBase->sd_LedActiveLow = (gpio.args[GPIO_ARG_FLAGS] & GPIO_ACTIVE_LOW) != 0;
}

void find_hardware(struct SDCardBase *SDCardBase, APTR DeviceTreeBase)
{
    /* On an error the address is not changed, it stays NULL */
    DT_GetRegAddress(DT_FindKeyByCompatible(NULL, "brcm,bcm2835-system-timer"), 0, &SDCardBase->sd_TimerBase, NULL);
    DT_GetRegAddress(DT_FindKeyByCompatible(NULL, "brcm,bcm2835-mbox"), 0, &SDCardBase->sd_MailBox, NULL);
    DT_GetRegAddress(DT_FindKeyByCompatible(NULL, "brcm,bcm2835-sdhost"), 0, &SDCardBase->sd_SDHOST, NULL);

    /* A second node for the same controller is for WiFi. The alias names the one of the card */
    APTR sdhc = DT_FindKeyByAlias("mmc");

    if (DT_IsCompatible(sdhc, "brcm,bcm2835-mmc") && DT_IsAvailable(sdhc))
        DT_GetRegAddress(sdhc, 0, &SDCardBase->sd_SDHC, NULL);

    find_gpio(SDCardBase, DeviceTreeBase);
    find_led(SDCardBase, DeviceTreeBase);
}

void set_up_pins(struct SDCardBase *SDCardBase)
{
    APTR gpio = SDCardBase->sd_GPIO;
    ULONG pin = SDCardBase->sd_LedPin;

    wr32(gpio, GPIO_FSEL4, (rd32(gpio, GPIO_FSEL4) & GPIO_FSEL4_KEEP) | GPIO_FSEL4_SD);
    wr32(gpio, GPIO_FSEL5, GPIO_FSEL5_SD);

    if (SDCardBase->sd_LedPinFree)
    {
        ULONG function = rd32(gpio, GPIO_FSEL(pin));

        function &= ~(GPIO_FSEL_MASK << GPIO_FSEL_SHIFT(pin));
        function |= GPIO_FSEL_OUTPUT << GPIO_FSEL_SHIFT(pin);
        wr32(gpio, GPIO_FSEL(pin), function);
    }
}

void led(int on, struct SDCardBase *SDCardBase)
{
    ULONG pin = SDCardBase->sd_LedPin;

    if (pin == 0)
        return;

    BOOL high = (on != 0) != SDCardBase->sd_LedActiveLow;

    wr32(SDCardBase->sd_GPIO, high ? GPIO_SET(pin) : GPIO_CLR(pin), 1UL << (pin % 32));
}
