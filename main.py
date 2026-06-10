import os
import torch.multiprocessing as multiprocessing

from data_collectors.delsys_data_collector_origin import data_worker as delsys_data_worker
from data_collectors.fsr_data_collector_raw import data_worker as fsr_data_worker
from data_collectors.optitrack_data_collector import data_worker as optitrack_data_worker
from tools.plot_realtime_backup import visualizer_fsr
from tools.plot_realtime_origin import visualizer_emg
from run import run


def get_optitrack_settings():
    server_ip     = "10.249.210.42"
    client_ip     = "10.249.210.42"
    use_multicast = True
    print(f"\n[OptiTrack] 연결 설정: Multicast | {client_ip}\n")
    return server_ip, client_ip, use_multicast


def execute_instruction(processes, start_queues, end_queues, exp_id, participant_id, condition_number, phase_number, target_value, duration, media_path):
    run(processes, start_queues, end_queues, str(exp_id), str(participant_id), str(condition_number), str(phase_number), str(target_value), int(duration), str(media_path))


if __name__ == "__main__":
    participant_id = "uvr"  ### 변경 필요
    SAVE_DIR       = os.path.join("dataset", participant_id)
    os.makedirs(SAVE_DIR, exist_ok=True)

    PINCH_IMG = r"assets/exps/Pinch.jpg"

    target_values_and_media_paths = [
        ("Act2","1","I-Press",            PINCH_IMG),
        ("Act2","1","M-Press",            PINCH_IMG),
        ("Act2","1","R-Press",            PINCH_IMG),
        ("Act2","1","P-Press",            PINCH_IMG),
        ("Act2","1","IM-Press",           PINCH_IMG),
        ("Act2","1","MR-Press",           PINCH_IMG),
        ("Act2","1","TI-Pinch",           PINCH_IMG),
        ("Act2","1","TM-Pinch",           PINCH_IMG),
        ("Act2","1","TIM-Pinch",          PINCH_IMG),
        ("Act2","1","TIMR-Pinch",         PINCH_IMG),
        ("Act2","1","TIMRP-Pinch",        PINCH_IMG),
        ("Act2","1","Quadpod",            PINCH_IMG),
        ("Act2","1","Parallel-Extension", PINCH_IMG),
        ("Act2","1","Palmar-Pinch",       PINCH_IMG),
        ("Act2","1","Power-Sphere",       PINCH_IMG),
        ("Act2","1","Ring",               PINCH_IMG),

        ("Act2","2","I-Press",            PINCH_IMG),
        ("Act2","2","M-Press",            PINCH_IMG),
        ("Act2","2","R-Press",            PINCH_IMG),
        ("Act2","2","P-Press",            PINCH_IMG),
        ("Act2","2","IM-Press",           PINCH_IMG),
        ("Act2","2","MR-Press",           PINCH_IMG),
        ("Act2","2","TI-Pinch",           PINCH_IMG),
        ("Act2","2","TM-Pinch",           PINCH_IMG),
        ("Act2","2","TIM-Pinch",          PINCH_IMG),
        ("Act2","2","TIMR-Pinch",         PINCH_IMG),
        ("Act2","2","TIMRP-Pinch",        PINCH_IMG),
        ("Act2","2","Quadpod",            PINCH_IMG),
        ("Act2","2","Parallel-Extension", PINCH_IMG),
        ("Act2","2","Palmar-Pinch",       PINCH_IMG),
        ("Act2","2","Power-Sphere",       PINCH_IMG),
        ("Act2","2","Ring",               PINCH_IMG),

        ("Act2","3","I-Press",            PINCH_IMG),
        ("Act2","3","M-Press",            PINCH_IMG),
        ("Act2","3","R-Press",            PINCH_IMG),
        ("Act2","3","P-Press",            PINCH_IMG),
        ("Act2","3","IM-Press",           PINCH_IMG),
        ("Act2","3","MR-Press",           PINCH_IMG),
        ("Act2","3","TI-Pinch",           PINCH_IMG),
        ("Act2","3","TM-Pinch",           PINCH_IMG),
        ("Act2","3","TIM-Pinch",          PINCH_IMG),
        ("Act2","3","TIMR-Pinch",         PINCH_IMG),
        ("Act2","3","TIMRP-Pinch",        PINCH_IMG),
        ("Act2","3","Quadpod",            PINCH_IMG),
        ("Act2","3","Parallel-Extension", PINCH_IMG),
        ("Act2","3","Palmar-Pinch",       PINCH_IMG),
        ("Act2","3","Power-Sphere",       PINCH_IMG),
        ("Act2","3","Ring",               PINCH_IMG),
    ]

    exp_id = None
    instructions = [
        {
            "exp_id":           exp_id,
            "participant_id":   participant_id,
            "condition_number": cond,
            "phase_number":     phase,
            "target_value":     target,
            "duration":         10,
            "media_path":       media,
        }
        for cond, phase, target, media in target_values_and_media_paths
    ]

    server_ip, client_ip, use_multicast = get_optitrack_settings()

    data_queues  = [multiprocessing.Queue() for _ in range(3)]
    start_queues = [multiprocessing.Queue() for _ in range(3)]
    end_queues   = [multiprocessing.Queue() for _ in range(3)]

    emg_data_queue       = multiprocessing.Queue()
    fsr_data_queue       = multiprocessing.Queue()
    optitrack_data_queue = multiprocessing.Queue()

    processes = [
        multiprocessing.Process(target=delsys_data_worker,    args=(data_queues[0], start_queues[0], end_queues[0], emg_data_queue),                                         name='DelSys Collector'),
        multiprocessing.Process(target=fsr_data_worker,       args=(data_queues[1], start_queues[1], end_queues[1], fsr_data_queue),                                          name='FSR Collector'),
        multiprocessing.Process(target=optitrack_data_worker, args=(data_queues[2], start_queues[2], end_queues[2], optitrack_data_queue, server_ip, client_ip, use_multicast), name='OptiTrack Collector'),
        multiprocessing.Process(target=visualizer_emg,        args=(emg_data_queue,  8,  "EMG"),                                                                               name='EMG visualizer'),
        multiprocessing.Process(target=visualizer_fsr,        args=(fsr_data_queue, 12, "FSR"),                                                                                name='FSR visualizer'),
    ]

    for p in processes:
        p.start()

    try:
        for instruction in instructions:
            duration         = int(instruction["duration"])
            condition_number = instruction["condition_number"]
            phase_number     = instruction["phase_number"]
            target_value     = instruction["target_value"]

            if exp_id is not None:
                emg_file_path       = os.path.join(SAVE_DIR, f"exp{exp_id}, P{participant_id}, C{condition_number}, phase{phase_number}, {target_value}, {duration}s, emg.csv")
                fsr_file_path       = os.path.join(SAVE_DIR, f"exp{exp_id}, P{participant_id}, C{condition_number}, phase{phase_number}, {target_value}, {duration}s, fsr.csv")
                optitrack_file_path = os.path.join(SAVE_DIR, f"exp{exp_id}, P{participant_id}, C{condition_number}, phase{phase_number}, {target_value}, {duration}s, optitrack.csv")
            else:
                emg_file_path       = os.path.join(SAVE_DIR, f"P{participant_id}, C{condition_number}, phase{phase_number}, {target_value}, {duration}s, emg.csv")
                fsr_file_path       = os.path.join(SAVE_DIR, f"P{participant_id}, C{condition_number}, phase{phase_number}, {target_value}, {duration}s, fsr.csv")
                optitrack_file_path = os.path.join(SAVE_DIR, f"P{participant_id}, C{condition_number}, phase{phase_number}, {target_value}, {duration}s, optitrack.csv")

            data_queues[0].put((duration, emg_file_path,       False))
            data_queues[1].put((duration, fsr_file_path,       False))
            data_queues[2].put((duration, optitrack_file_path, False))

            print(">>> BEFORE run()", instruction)
            execute_instruction(processes, start_queues, end_queues, **instruction)
            print(">>> AFTER run()",  instruction)

    except KeyboardInterrupt:
        print("\n[Main] Ctrl+C 감지 — 종료 중...")

    finally:
        for q in data_queues:
            q.put((-1, -1, True))
        for sq in start_queues:
            sq.put(True)
        for p in processes:
            p.join(timeout=3)
        print("[Main] 종료 완료.")