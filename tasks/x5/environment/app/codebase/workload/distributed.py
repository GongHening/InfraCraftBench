# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable deterministic Gloo operations, shared by the supplied workload."""
import torch
import torch.distributed as dist


def reduce_gradients(model, world_size):
    parameters = list(model.parameters())
    flat = torch.cat([parameter.grad.reshape(-1) for parameter in parameters])
    dist.all_reduce(flat, op=dist.ReduceOp.SUM)
    flat.mul_(1.0 / world_size)
    offset = 0
    for parameter in parameters:
        count = parameter.numel()
        parameter.grad.copy_(flat[offset:offset + count].view_as(parameter))
        offset += count


def global_loss(local_loss, world_size):
    value = local_loss.detach().reshape(1).to(torch.float32)
    gathered = [torch.empty_like(value) for _ in range(world_size)]
    dist.all_gather(gathered, value)
    return torch.cat(gathered).mean().item()
