import { prisma } from "../db/prisma";
import { producer } from "../kafka/producer";

const POLL_INTERVAL_MS = 1000;
const BATCH_SIZE = 50;

export function startOutboxRelay() : NodeJS.Timeout {
    return setInterval(async () => {

        try {

            const events = await prisma.outboxEvent.findMany({
                where : { status : 'PENDING' },
                orderBy : { createdAt : 'asc' },
                take : BATCH_SIZE
            });

            if (events.length === 0) return;

            for (const event of events) {

                try {
                    await producer.send({
                        topic : event.topic,
                        messages : [
                            {
                                key : event.key,
                                value : JSON.stringify(event.payload),
                                headers: (event.headers as Record<string, string> | null) ?? undefined,
                            }
                        ]
                    });

                    await prisma.outboxEvent.update({
                        where : { id : event.id },
                        data : { status : 'SENT', publishedAt : new Date() },
                    });

                } catch (error) {
                    await prisma.outboxEvent.update({
                        where : { id : event.id },
                        data : { attempts : { increment : 1 }},
                    });
                    console.error(`[Outbox] Failed to publish event ${event.id}:`, error);
                }
            }
            
        } catch (error) {

            console.error('[Outbox] Poll cycle error:', error);
            
        }
    }, POLL_INTERVAL_MS);
}