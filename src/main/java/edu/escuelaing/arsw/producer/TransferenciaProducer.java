package edu.escuelaing.arsw.producer;


import edu.escuelaing.arsw.model.TransferenciaCreada;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.connection.stream.*;

import org.springframework.stereotype.Service;


import java.util.Map;


@Service
public class TransferenciaProducer {


    private final RedisTemplate<String,Object> redisTemplate;


    private static final String STREAM =
            "banco.transferencias";


    public TransferenciaProducer(
            RedisTemplate<String,Object> redisTemplate
    ){

        this.redisTemplate = redisTemplate;

    }



    public RecordId crearTransferencia(){


        TransferenciaCreada evento =
                new TransferenciaCreada(
                        "evt-001",
                        "tr-987",
                        "cta-101",
                        "cta-202",
                        "150000",
                        "COP"
                );


        Map<String,String> datos = Map.of(

                "eventType",
                "TransferenciaCreada",

                "eventId",
                evento.getEventId(),

                "transferId",
                evento.getTransferId(),

                "from",
                evento.getFrom(),

                "to",
                evento.getTo(),

                "amount",
                evento.getAmount(),

                "currency",
                evento.getCurrency(),

                "createdAt",
                evento.getCreatedAt()

        );



        return redisTemplate
                .opsForStream()
                .add(
                    StreamRecords
                    .newRecord()
                    .in(STREAM)
                    .ofStrings(datos)
                );

    }

}