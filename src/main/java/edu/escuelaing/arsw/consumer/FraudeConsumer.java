package edu.escuelaing.arsw.consumer;


import org.springframework.stereotype.Service;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.connection.stream.*;

import jakarta.annotation.PostConstruct;
import java.time.Duration;

@Service
public class FraudeConsumer {


    private final RedisTemplate<String,Object> redis;


    public FraudeConsumer(
            RedisTemplate<String,Object> redis
    ){
        this.redis = redis;
    }



    @PostConstruct
    public void iniciar(){


        Thread.startVirtualThread(() -> {


            while(true){


                var mensajes =
                redis.opsForStream()
                .read(
                    Consumer.from(
                        "fraude-group",
                        "fraude-1"
                    ),
                    StreamReadOptions
                    .empty()
                    .count(1)
                    .block(Duration.ofSeconds(5)),

                    StreamOffset
                    .create(
                      "banco.transferencias",
                      ReadOffset.lastConsumed()
                    )
                );



                if(!mensajes.isEmpty()){


                    System.out.println(
                    "FRAUDE procesa: "
                    + mensajes
                    );


                    redis.opsForStream()
                    .acknowledge(
                    "banco.transferencias",
                    "fraude-group",
                    mensajes.get(0)
                    .getId()
                    );

                }


            }


        });

    }

}