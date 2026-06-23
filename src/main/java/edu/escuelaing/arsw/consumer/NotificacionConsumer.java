package edu.escuelaing.arsw.consumer;


import org.springframework.stereotype.Service;
import jakarta.annotation.PostConstruct;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.connection.stream.*;
import java.time.Duration;

@Service
public class NotificacionConsumer {


private final RedisTemplate<String,Object> redis;


public NotificacionConsumer(
    RedisTemplate<String,Object> redis){

    this.redis=redis;

    }



    @PostConstruct
    public void iniciar(){


        Thread.startVirtualThread(()->{


        while(true){


        var mensajes =
        redis.opsForStream()
        .read(
        Consumer.from(
        "notif-group",
        "notif-1"
        ),

        StreamReadOptions
        .empty()
        .count(1)
        .block(Duration.ofSeconds(5)),

        StreamOffset.create(
        "banco.transferencias",
        ReadOffset.lastConsumed()
        )
        );



        if(!mensajes.isEmpty()){


        System.out.println(
        "NOTIFICACION:"
        +mensajes
        );


        redis.opsForStream()
        .acknowledge(
        "banco.transferencias",
        "notif-group",
        mensajes.get(0).getId()
        );


        }



    }


    });


  }


}