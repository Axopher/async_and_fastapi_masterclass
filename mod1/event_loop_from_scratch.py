from collections import deque


def task(name):
    print(f'task {name} started')
    yield "pause"
    print(f'task {name} resumed')
    yield "pause"
    print(f'task {name} resumed again')
    yield "pause"
    print(f'task {name} finished')


def event_loop(tasks):
    queue = deque(tasks)  
    while queue:
        task = queue.popleft()
        try:
            next(task)
            queue.append(task)
        except StopIteration:
            pass


t1 = task("A")
t2 = task("B")
event_loop([t1,t2])
