#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>

#include "FreeRTOS.h"
#include "task.h"
#include "queue.h"
#include "semphr.h"

/* =========================================================================
 * НАЛАШТУВАННЯ ВАРІАНТУ 12 (відповідає п. 2 таблиці: 12 mod 10 = 2)
 * Та перемикачі для Кроку 6 (Додаткові експерименти)
 * ========================================================================= */

 /* Довжина черги:
  * - Базовий варіант: 10
  * - Експеримент 2 (Крок 6): змінити на 1 */
#define QUEUE_LEN               10

  /* Пріоритети задач (Крок 6):
   * - Базовий режим (Producer > Consumer): PRODUCER = 2, CONSUMER = 1
   * - Експеримент 1 (Consumer > Producer): PRODUCER = 1, CONSUMER = 2 */
#define PRIO_PRODUCER           2
#define PRIO_CONSUMER           1
#define PRIO_MONITOR            3

   /* Тайм-аути за варіантом 12 (п. 2) */
#define SEND_TIMEOUT_MS         0       /* 0 (non-blocking) */
#define RECV_TIMEOUT_MS         500     /* 500 мс */

/* Періоди виконання задач (мс) */
#define PRODUCER_PERIOD_MS      120
#define CONSUMER_PERIOD_MS      250
#define MONITOR_PERIOD_MS       300

/* Структура даних у черзі згідно з варіантом */
typedef struct {
    float temp;
    uint32_t id;
} sensor_msg_t;

#define QUEUE_ITEM_SIZE         sizeof(sensor_msg_t)

/* Дескриптор черги та м'ютекс для чистого виводу в консоль */
static QueueHandle_t qData = NULL;
static SemaphoreHandle_t xPrintMutex = NULL;

/* Допоміжна функція безпечного виводу (щоб рядки різних задач не склеювались) */
static void safe_print_producer(const sensor_msg_t* msg, BaseType_t status, TickType_t tick)
{
    xSemaphoreTake(xPrintMutex, portMAX_DELAY);
    if (status == pdPASS) {
        printf("[Producer] Sent  -> ID: %lu, Temp: %.2f C (tick %lu)\n",
            (unsigned long)msg->id,
            msg->temp,
            (unsigned long)tick);
    }
    else {
        printf("[Producer] FULL! -> Dropped ID: %lu (timeout = 0 ms, tick %lu)\n",
            (unsigned long)msg->id,
            (unsigned long)tick);
    }
    fflush(stdout);
    xSemaphoreGive(xPrintMutex);
}

/* =========================================================================
 * Задача 1: Producer (формує структуру {temp, id} та неблокуюче шле в чергу)
 * ========================================================================= */
static void vProducer(void* arg)
{
    (void)arg;
    sensor_msg_t msg;
    msg.id = 100;
    msg.temp = 22.0f;

    for (;;) {
        msg.id++;
        /* Імітація зміни температури в межах 20.0 .. 29.5 C */
        msg.temp = 20.0f + (float)((msg.id * 7) % 100) / 10.0f;

        /* Тайм-аут відправки = 0 (non-blocking) згідно з варіантом */
        BaseType_t res = xQueueSend(qData, &msg, pdMS_TO_TICKS(SEND_TIMEOUT_MS));
        safe_print_producer(&msg, res, xTaskGetTickCount());

        vTaskDelay(pdMS_TO_TICKS(PRODUCER_PERIOD_MS));
    }
}

/* =========================================================================
 * Задача 2: Consumer (приймає структуру з тайм-аутом 500 мс та обробляє)
 * ========================================================================= */
static void vConsumer(void* arg)
{
    (void)arg;
    sensor_msg_t rxMsg;

    for (;;) {
        /* Тайм-аут прийому = 500 мс згідно з варіантом */
        BaseType_t res = xQueueReceive(qData, &rxMsg, pdMS_TO_TICKS(RECV_TIMEOUT_MS));

        xSemaphoreTake(xPrintMutex, portMAX_DELAY);
        if (res == pdPASS) {
            printf("[Consumer] Got   <- ID: %lu, Temp: %.2f C (tick %lu)%s\n",
                (unsigned long)rxMsg.id,
                rxMsg.temp,
                (unsigned long)xTaskGetTickCount(),
                (rxMsg.temp > 27.0f) ? " [HIGH TEMP!]" : "");
        }
        else {
            printf("[Consumer] Timeout waiting for data (500 ms, tick %lu)\n",
                (unsigned long)xTaskGetTickCount());
        }
        fflush(stdout);
        xSemaphoreGive(xPrintMutex);

        vTaskDelay(pdMS_TO_TICKS(CONSUMER_PERIOD_MS));
    }
}

/* =========================================================================
 * Задача 3: Monitor (періодично перевіряє стан черги uxQueueMessagesWaiting)
 * ========================================================================= */
static void vMonitor(void* arg)
{
    (void)arg;

    for (;;) {
        UBaseType_t waiting = uxQueueMessagesWaiting(qData);
        UBaseType_t spaces = uxQueueSpacesAvailable(qData);

        xSemaphoreTake(xPrintMutex, portMAX_DELAY);
        printf("[Monitor]  Queue status: %lu / %d messages waiting (free: %lu, tick %lu)\n",
            (unsigned long)waiting,
            QUEUE_LEN,
            (unsigned long)spaces,
            (unsigned long)xTaskGetTickCount());
        fflush(stdout);
        xSemaphoreGive(xPrintMutex);

        vTaskDelay(pdMS_TO_TICKS(MONITOR_PERIOD_MS));
    }
}

/* =========================================================================
 * Точка входу (викликається з main.c)
 * ========================================================================= */
void main_blinky(void)
{
    xPrintMutex = xSemaphoreCreateMutex();
    configASSERT(xPrintMutex != NULL);

    /* Крок 1. Створення черги для структури {float temp; uint32_t id;} */
    qData = xQueueCreate(QUEUE_LEN, QUEUE_ITEM_SIZE);
    configASSERT(qData != NULL);

    printf("=== Lab 3: FreeRTOS Queues (Variant 12 -> Row 2) ===\n");
    printf("Config: QUEUE_LEN=%d, PRIO_PRODUCER=%d, PRIO_CONSUMER=%d, SendTimeout=%dms, RecvTimeout=%dms\n\n",
        QUEUE_LEN, PRIO_PRODUCER, PRIO_CONSUMER, SEND_TIMEOUT_MS, RECV_TIMEOUT_MS);
    fflush(stdout);

    /* Створення 3 задач: Producer, Consumer, Monitor */
    xTaskCreate(vProducer, "Producer", 1024, NULL, PRIO_PRODUCER, NULL);
    xTaskCreate(vConsumer, "Consumer", 1024, NULL, PRIO_CONSUMER, NULL);
    xTaskCreate(vMonitor, "Monitor", 1024, NULL, PRIO_MONITOR, NULL);

    vTaskStartScheduler();

    for (;;) {
    }
}